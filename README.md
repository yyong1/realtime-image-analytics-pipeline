# Real-Time Image Analytics Pipeline

Kafka · OpenCV/YOLOv4-tiny · Elasticsearch · Kibana · MapReduce (local or AWS EMR)

Images drop into `data/images/`, get streamed through Kafka, detected by YOLO,
indexed into Elasticsearch, and aggregated by MapReduce — all from a single command.

---

## Architecture

```
data/images/  →  [Kafka Producer]  →  Kafka  →  [OpenCV Consumer]
                                                       │
                                              YOLO object detection
                                                       │
                                          ┌────────────┴────────────┐
                                     Elasticsearch            data/metadata/
                                      (live queries)           (JSONL files)
                                          │                         │
                                        Kibana              [MapReduce]
                                                           data/output/
                                                      (or AWS EMR S3 output)
```

---

## Prerequisites

| Requirement | Version |
|---|---|
| Python | 3.12+ |
| Docker Desktop | running |
| AWS IAM user (EMR mode only) | see below |

---

## Setup

### 1. Clone and enter the project

```bash
git clone <repo-url>
cd 2026-group2
```

### 2. Create a virtual environment

```bash
python3.12 -m venv venv
source venv/bin/activate      # Windows: venv\Scripts\activate
```

### 3. Configure environment variables

```bash
cp .env.example .env
```

Open `.env` and fill in at minimum:

```dotenv
# Required for local mode
KAFKA_BROKER=localhost:9092
KAFKA_TOPIC=image-paths
ES_HOST=http://localhost:9200
ES_INDEX=image-metadata
IMAGE_DIR=data/images
METADATA_DIR=data/metadata
```

For **AWS EMR mode** (`--emr` flag) also set:

```dotenv
IAM_PUBLIC=<your-iam-access-key-id>
IAM_SECRET=<your-iam-secret-access-key>

# One of these two must be set (EMR_EC2_SUBNET_ID is the newer name):
EMR_SUBNET=subnet-xxxxxxxxxxxxxxxxx
# or
EMR_EC2_SUBNET_ID=subnet-xxxxxxxxxxxxxxxxx

AWS_REGION=us-east-1
AWS_ACCESS_KEY_ID=<same as IAM_PUBLIC>
AWS_SECRET_ACCESS_KEY=<same as IAM_SECRET>
S3_BUCKET=your-bucket-name
S3_METADATA_PREFIX=metadata/
EMR_LOG_URI=s3://your-bucket/logs/
EMR_CLUSTER_ID=j-XXXXXXXXXXXXX
```

### 4. AWS IAM permissions (EMR mode only)

The IAM user identified by `IAM_PUBLIC` / `IAM_SECRET` must have these two
AWS-managed policies attached:

| Policy | Why |
|---|---|
| `AmazonEMRFullAccessPolicy_v2` | Create/describe/submit steps to EMR clusters |
| `AmazonS3FullAccess` | Upload metadata, read MapReduce output, write logs |

Attach via AWS Console → IAM → Users → your user → Add permissions → Attach policies directly.

### 5. Add images

Copy `.jpg`, `.jpeg`, `.png`, or `.bmp` files into `data/images/`.

```bash
# Example: download COCO val2017 subset
# https://cocodataset.org/#download
```

### 6. Run the pipeline

```bash
python main.py --once --emr --keep-docker
```

Dependencies install automatically on first run. YOLO model weights (~23 MB) download automatically.

---

## Usage

```
python main.py [flags]
```

### Flags

| Flag | Default | Description |
|---|---|---|
| *(no flags)* | — | Continuous mode. Streams images, runs MapReduce every 10 min. Press Ctrl+C to stop and run a final aggregation. |
| `--once` | — | Process all images once, run MapReduce, stop Docker, and exit. |
| `--emr` | — | Use AWS EMR for MapReduce instead of the local runner. Requires AWS env vars set in `.env`. |
| `--stop` | — | Stop Docker services and exit. Does not run MapReduce. |
| `--mapreduce-only` | — | Run MapReduce on existing `data/metadata/` files and exit. No Kafka/Docker startup. Combine with `--emr` to submit to EMR. |
| `--mr-interval N` | `600` | Seconds between MapReduce runs in continuous mode. |
| `--drain-time N` | `60` | Seconds to wait for the consumer to finish after the producer exits (`--once` only). |
| `--keep-docker` | — | Keep Docker services running after `--once` completes (Kibana stays accessible). |
| `--keep-kafka-docker-volume` | — | Skip Kafka volume reset on startup. Preserves existing topic data and cluster ID across restarts. |

### Common invocations

```bash
# One-shot run, keep Kibana up for inspection
python main.py --once --keep-docker

# One-shot with EMR MapReduce, give consumer 2 min to drain
python main.py --once --emr --drain-time 120

# Continuous with EMR, aggregate every 30 min
python main.py --emr --mr-interval 1800

# Just re-aggregate existing metadata locally
python main.py --mapreduce-only

# Just re-aggregate on EMR (no pipeline restart)
python main.py --mapreduce-only --emr

# Stop everything
python main.py --stop
```

---

## Kibana quick-start

1. Open `http://localhost:5601`
2. **Stack Management → Index Patterns → Create** — pattern: `image-metadata`
3. **Dashboard → Lens** — field: `object_labels`, aggregation: Terms

---

## Output locations

| Path | Contents |
|---|---|
| `data/metadata/` | Raw JSONL detection results (one record per image) |
| `data/output/<timestamp>/` | MapReduce aggregated counts (local mode) |
| Elasticsearch index `image-metadata` | All detections, queryable in Kibana |
| S3 bucket (EMR mode) | JSONL metadata + MapReduce output |

---

## Troubleshooting

**Docker won't start** — make sure Docker Desktop is running before invoking `main.py`.

**Kafka keeps failing** — run `python main.py --stop` then retry; the volume reset (runs automatically) clears a corrupt cluster ID.

**`S3 bucket check failed`** — verify `S3_BUCKET` exists in your AWS account and region, and that the IAM user has `AmazonS3FullAccess`.

**`EMR cluster is in state 'TERMINATED'`** — create a new cluster: AWS Console → EMR → Create cluster, then update `EMR_CLUSTER_ID` in `.env`.

**No images found** — add `.jpg`/`.png`/`.bmp` files to `data/images/` before running.

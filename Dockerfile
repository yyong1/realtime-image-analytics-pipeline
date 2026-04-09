FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    libglib2.0-0 \
    libgl1 \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .

RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt

COPY config ./config
COPY kafka ./kafka
COPY .env.example ./.env.example

# Override the command in Docker Compose, ECS, EKS, or kubectl depending on the workload.
CMD ["python", "kafka/producer.py"]

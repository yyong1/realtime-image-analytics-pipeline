"""
Elasticsearch indexer for OpenCV image metadata.

Creates the index with the correct mapping on first use, then provides a
single `index_metadata(doc)` function used by the OpenCV consumer.

The mapping is designed for the metadata schema produced by opencv/main.py:
{
    "image_path": str,
    "image_id": str,
    "ingested_at": ISO-8601 str,
    "dimensions": {"width": int, "height": int},
    "recognized_objects": [{"label": str, "confidence": float, "box": [...]}],
    "dominant_colors": [[R, G, B], ...],
}

Extra fields added by the consumer (kafka_offset, kafka_partition) are
stored as-is via dynamic mapping.
"""

import json
import os
import sys
from pathlib import Path

from dotenv import load_dotenv
from elasticsearch import Elasticsearch, NotFoundError

PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")

ES_HOST  = os.getenv("ES_HOST",  "http://localhost:9200")
ES_INDEX = os.getenv("ES_INDEX", "image-metadata")

_INDEX_MAPPING = {
    "properties": {
        "@timestamp":  {"type": "date"},           # Kibana time-series field
        "image_path":  {"type": "keyword"},
        "image_id":    {"type": "keyword"},
        "ingested_at": {"type": "date"},
        "dimensions": {
            "properties": {
                "width":  {"type": "integer"},
                "height": {"type": "integer"},
            }
        },
        # nested so each object can be queried independently
        "recognized_objects": {
            "type": "nested",
            "properties": {
                "label":      {"type": "keyword"},
                "confidence": {"type": "float"},
                "box":        {"type": "integer"},
            },
        },
        # dominant_colors stored as JSON string (array-of-arrays not indexable)
        "dominant_colors": {"type": "keyword", "index": False},
        # flat label list — powers Kibana Terms aggregations without nested queries
        "object_labels": {"type": "keyword"},
        "object_count":  {"type": "integer"},
    }
}

_client: Elasticsearch | None = None
_index_ready: bool = False


def _get_client() -> Elasticsearch:
    global _client
    if _client is None:
        _client = Elasticsearch(ES_HOST)
    return _client


def ensure_index() -> None:
    """Create the index with the mapping if it does not already exist."""
    global _index_ready
    if _index_ready:
        return
    es = _get_client()
    # elasticsearch-py 8.x raises NotFoundError instead of returning False
    # so we use try/except instead of if not es.indices.exists()
    try:
        es.indices.get(index=ES_INDEX)
    except NotFoundError:
        es.indices.create(index=ES_INDEX, mappings=_INDEX_MAPPING)
        print(f"[ES] Created index '{ES_INDEX}'")
    _index_ready = True


def _recreate_index() -> None:
    """Delete and recreate the index — called when a mapping conflict is detected."""
    global _index_ready
    es = _get_client()
    try:
        es.indices.delete(index=ES_INDEX)
        print(f"[ES] Dropped stale index '{ES_INDEX}' (mapping conflict)")
    except NotFoundError:
        pass
    es.indices.create(index=ES_INDEX, mappings=_INDEX_MAPPING)
    print(f"[ES] Recreated index '{ES_INDEX}' with current mapping")
    _index_ready = True


def index_metadata(metadata: dict) -> None:
    """Index one metadata document, adding denormalised helper fields."""
    es = _get_client()
    ensure_index()

    doc = dict(metadata)

    # @timestamp — required for Kibana time-series queries (e.g. detections per hour)
    doc["@timestamp"] = doc.get("ingested_at")

    # dominant_colors is [[R,G,B],...] — serialize to string, not indexable as object
    if "dominant_colors" in doc:
        doc["dominant_colors"] = json.dumps(doc["dominant_colors"])

    # flat keyword list — powers Kibana Terms aggregations without nested queries
    objects = metadata.get("recognized_objects", [])
    doc["object_labels"] = list({obj["label"] for obj in objects if "label" in obj})
    doc["object_count"]  = len(objects)

    try:
        es.index(index=ES_INDEX, document=doc)
    except Exception as exc:
        body   = getattr(exc, "body", None) or {}
        reason = body.get("error", {}).get("reason", str(exc)) if isinstance(body, dict) else str(exc)
        # mapping conflict — drop stale index, recreate, retry once
        if "mapper_parsing_exception" in reason or "illegal_argument" in reason.lower():
            print(f"[ES] Mapping conflict ({reason}) — recreating index…")
            global _index_ready
            _index_ready = False
            _recreate_index()
            es.index(index=ES_INDEX, document=doc)
        else:
            raise

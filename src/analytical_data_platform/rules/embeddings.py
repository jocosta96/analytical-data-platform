"""Embedding text, content hash, and vector checks."""

import hashlib
import math
import numbers

MODEL_NAME = "sentence-transformers/all-MiniLM-L6-v2"
MODEL_REVISION = "1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
EMBEDDING_DIMENSION = 384
INVALID_EMBEDDING = "INVALID_EMBEDDING"


def embedding_text(title: object, summary: object) -> str:
    """Text sent to the embedding model."""
    return f"{_text(title)}. {_text(summary)}"


def embedding_content_hash(title: object, summary: object) -> str:
    """SHA-256 of the embedding text."""
    payload = embedding_text(title, summary).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def is_valid_embedding(values: object, dimension: int = EMBEDDING_DIMENSION) -> bool:
    """True when the vector has the expected length and every value is finite."""
    if not isinstance(values, (list, tuple)):
        return False
    if len(values) != dimension:
        return False
    for item in values:
        if isinstance(item, bool) or not isinstance(item, numbers.Real):
            return False
        if not math.isfinite(float(item)):
            return False
    return True


def _text(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, float) and math.isnan(value):
        return ""
    return str(value)

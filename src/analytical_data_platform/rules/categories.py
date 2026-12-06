"""Map one category or industry label onto the article taxonomy."""

import math
import re
from collections.abc import Mapping
from dataclasses import dataclass

MISSING = "MISSING"
MAPPED = "MAPPED"
UNMAPPED = "UNMAPPED"
AI_ML = "AI_ML"

DEFAULT_CATEGORY_MAPPING: dict[str, str] = {
    # AI & Machine Learning
    "ai": AI_ML,
    "ai & ml": AI_ML,
    "ai and ml": AI_ML,
    "ai ml": AI_ML,
    "ai/ml": AI_ML,
    "artificial intelligence": AI_ML,
    "artificial intelligence machine learning": AI_ML,
    "machine learning": AI_ML,
    # FinTech & Finance
    "finance": "FINTECH",
    "financial technology": "FINTECH",
    "fintech": "FINTECH",
    # Cybersecurity & InfoSec
    "cyber security": "CYBERSECURITY",
    "cybersecurity": "CYBERSECURITY",
    "infosec": "CYBERSECURITY",
    "security": "CYBERSECURITY",
    # Cloud
    "cloud": "CLOUD",
    "cloud computing": "CLOUD",
    "cloud services": "CLOUD",
    # Data & Analytics
    "analytics": "DATA_ANALYTICS",
    "big data": "DATA_ANALYTICS",
    "data analytics": "DATA_ANALYTICS",
    # Software & SaaS
    "enterprise software": "SAAS_SOFTWARE",
    "saas": "SAAS_SOFTWARE",
    "software": "SAAS_SOFTWARE",
}


@dataclass(frozen=True)
class CategoryParse:
    """Standard category for one source label."""

    original_value: str | None
    normalized: str | None
    status: str


def category_key(value: str) -> str:
    """Collapse a label to the key used by the category mapping."""
    text = value.strip().lower()
    text = re.sub(r"[/_]+", " ", text)
    text = re.sub(r"[^a-z0-9]+", " ", text)
    return re.sub(r"\s+", " ", text).strip()


def normalize_category(
    value: object, mapping: Mapping[str, str] | None = None
) -> CategoryParse:
    """Return the taxonomy code for one label, or mark it missing or unmapped."""
    labels = mapping if mapping is not None else DEFAULT_CATEGORY_MAPPING
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return CategoryParse(None, None, MISSING)
    text = value if isinstance(value, str) else str(value)
    if text.strip() == "":
        return CategoryParse(text, None, MISSING)
    normalized = labels.get(category_key(text))
    if normalized is None:
        return CategoryParse(text, None, UNMAPPED)
    return CategoryParse(text, normalized, MAPPED)


def display_label(parsed: CategoryParse) -> str | None:
    """Use the taxonomy code when mapped, otherwise the original label."""
    if parsed.status == MAPPED:
        return parsed.normalized
    if parsed.original_value is None:
        return None
    stripped = parsed.original_value.strip()
    return stripped or None

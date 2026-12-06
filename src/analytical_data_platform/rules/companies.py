"""Resolve one article company name against the company catalog.

Matching order is exact canonical name, explicit alias, then RapidFuzz.
A score at or above the accept threshold is a match only when no other
candidate also reaches that threshold. Scores in the review band stay
ambiguous and do not receive a company id.
"""

import hashlib
import math
import re
from dataclasses import dataclass

from rapidfuzz import fuzz, process

MATCHED = "MATCHED"
AMBIGUOUS = "AMBIGUOUS"
UNMATCHED = "UNMATCHED"
EXACT = "EXACT"
ALIAS = "ALIAS"
FUZZY = "FUZZY"


@dataclass(frozen=True)
class CompanyRecord:
    """One canonical company and its explicit aliases."""

    company_name: str
    aliases: tuple[str, ...] = ()


@dataclass(frozen=True)
class CompanyMatch:
    """Resolution of one article company name."""

    status: str
    method: str | None
    score: float | None
    company_id: str | None
    canonical_name: str | None
    candidate_name: str | None


def normalize_company_name(value: str) -> str:
    """Case-fold a company name and collapse internal whitespace."""
    return re.sub(r"\s+", " ", value.strip().casefold())


def company_id_for(company_name: str) -> str:
    """Deterministic id derived from the normalized canonical name."""
    normalized = normalize_company_name(company_name)
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


class CompanyIndex:
    """In-memory catalog used to resolve many article names."""

    def __init__(self, companies: tuple[CompanyRecord, ...]) -> None:
        exact: dict[str, CompanyRecord | None] = {}
        for company in companies:
            key = normalize_company_name(company.company_name)
            exact[key] = None if key in exact else company
        aliases: dict[str, CompanyRecord | None] = {}
        for company in companies:
            canonical = normalize_company_name(company.company_name)
            if exact.get(canonical) is None:
                continue
            for alias in company.aliases:
                key = normalize_company_name(alias)
                if key == "" or key == canonical or key in exact:
                    continue
                aliases[key] = None if key in aliases else company
        self._exact = exact
        self._aliases = aliases
        self._fuzzy = {
            key: company for key, company in exact.items() if company is not None
        }

    def match(
        self,
        article_company_name: object,
        *,
        accept_threshold: int,
        review_threshold: int,
    ) -> CompanyMatch:
        """Resolve one article company name."""
        name = _as_name(article_company_name)
        if name is None:
            return _unmatched(None)
        key = normalize_company_name(name)
        exact = self._exact.get(key)
        if key in self._exact and exact is None:
            return _ambiguous(EXACT, 100.0, None)
        if exact is not None:
            return _matched(exact, EXACT, 100.0)
        alias = self._aliases.get(key)
        if key in self._aliases and alias is None:
            return _ambiguous(ALIAS, 100.0, None)
        if alias is not None:
            return _matched(alias, ALIAS, 100.0)
        return self._fuzzy_match(key, accept_threshold, review_threshold)

    def _fuzzy_match(
        self, key: str, accept_threshold: int, review_threshold: int
    ) -> CompanyMatch:
        if not self._fuzzy:
            return _unmatched(None)
        scored = process.extract(key, list(self._fuzzy), scorer=fuzz.WRatio, limit=2)
        if not scored:
            return _unmatched(None)
        best_name, best_score, _index = scored[0]
        second_score = float(scored[1][1]) if len(scored) > 1 else None
        score = float(best_score)
        candidate = self._fuzzy[str(best_name)].company_name
        if score >= accept_threshold and (
            second_score is None or second_score < accept_threshold
        ):
            return _matched(self._fuzzy[str(best_name)], FUZZY, score)
        if score >= review_threshold:
            return _ambiguous(FUZZY, score, candidate)
        return CompanyMatch(UNMATCHED, None, score, None, None, candidate)


def match_company(
    article_company_name: object,
    companies: tuple[CompanyRecord, ...],
    *,
    accept_threshold: int = 95,
    review_threshold: int = 85,
) -> CompanyMatch:
    """Resolve one article company name against a catalog."""
    return CompanyIndex(companies).match(
        article_company_name,
        accept_threshold=accept_threshold,
        review_threshold=review_threshold,
    )


def _as_name(value: object) -> str | None:
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return None
    text = value if isinstance(value, str) else str(value)
    stripped = text.strip()
    return stripped or None


def _matched(company: CompanyRecord, method: str, score: float) -> CompanyMatch:
    return CompanyMatch(
        MATCHED,
        method,
        score,
        company_id_for(company.company_name),
        company.company_name,
        company.company_name,
    )


def _ambiguous(method: str, score: float, candidate: str | None) -> CompanyMatch:
    return CompanyMatch(AMBIGUOUS, method, score, None, None, candidate)


def _unmatched(score: float | None) -> CompanyMatch:
    return CompanyMatch(UNMATCHED, None, score, None, None, None)

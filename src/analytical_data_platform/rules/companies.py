"""Resolve one article company name against the company catalog.

Comparison uses a match key: Unicode cleanup, punctuation, a leading
article, trailing legal forms, then a compact form with spaces removed.
Matching order on that key is exact canonical name, explicit alias, then
a slash-joined name whose every part is the same company, then RapidFuzz.
A score at or above the accept threshold is a match only when no other
candidate also reaches that threshold. Scores in the review band stay
ambiguous and do not receive a company id.

``company_id`` still uses the lighter identity key, case-fold plus
collapsed whitespace, so existing ids do not move.
"""

import hashlib
import math
import re
import unicodedata
from collections.abc import Collection, Mapping, Sequence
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


_PUNCTUATION = re.compile(r"[.,'’\-/()]+")
_WHITESPACE = re.compile(r"\s+")
_LEGAL_SUFFIXES = frozenset(
    {
        "ag",
        "bv",
        "co",
        "corp",
        "corporation",
        "gmbh",
        "inc",
        "incorporated",
        "limited",
        "llc",
        "llp",
        "lp",
        "ltd",
        "nv",
        "plc",
        "sa",
        "technologies",
    }
)


def normalize_company_name(value: str) -> str:
    """Case-fold a company name and collapse internal whitespace."""
    return _WHITESPACE.sub(" ", value.strip().casefold())


def company_match_key(value: str) -> str:
    """Compact comparison key. Spacing and trailing legal forms do not differ."""
    text = unicodedata.normalize("NFKC", value).casefold()
    text = text.replace("&", " and ")
    text = _PUNCTUATION.sub(" ", text)
    text = _WHITESPACE.sub(" ", text).strip()
    tokens = text.split(" ") if text else []
    if tokens and tokens[0] == "the":
        tokens = tokens[1:]
    while len(tokens) > 1 and tokens[-1] in _LEGAL_SUFFIXES:
        tokens.pop()
    return "".join(tokens)


def group_company_aliases(
    rows: Sequence[tuple[str, str]],
    catalog_names: Collection[str],
) -> Mapping[str, tuple[str, ...]]:
    """Group alias strings by canonical company name.

    ``company_name`` must be a catalog name. A blank alias is rejected.
    """
    catalog = {name.strip(): name.strip() for name in catalog_names}
    grouped: dict[str, list[str]] = {}
    for company_name, alias in rows:
        canonical = company_name.strip()
        alternate = alias.strip()
        if canonical not in catalog:
            raise ValueError(
                f"Alias company_name {company_name!r} is not in the company batch."
            )
        if alternate == "":
            raise ValueError(f"Alias for {canonical!r} is blank.")
        aliases = grouped.setdefault(canonical, [])
        if alternate not in aliases:
            aliases.append(alternate)
    return {name: tuple(aliases) for name, aliases in grouped.items()}


def company_id_for(company_name: str) -> str:
    """Deterministic id derived from the normalized canonical name."""
    normalized = normalize_company_name(company_name)
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


class CompanyIndex:
    """In-memory catalog used to resolve many article names."""

    def __init__(self, companies: tuple[CompanyRecord, ...]) -> None:
        exact: dict[str, CompanyRecord | None] = {}
        for company in companies:
            key = company_match_key(company.company_name)
            exact[key] = None if key in exact else company
        aliases: dict[str, CompanyRecord | None] = {}
        for company in companies:
            canonical = company_match_key(company.company_name)
            if exact.get(canonical) is None:
                continue
            for alias in company.aliases:
                key = company_match_key(alias)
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
        key = company_match_key(name)
        resolved = self._exact_or_alias(key)
        if resolved is not None:
            return resolved
        slashed = self._slash_consensus(name)
        if slashed is not None:
            return slashed
        if key == "":
            return _unmatched(None)
        return self._fuzzy_match(key, accept_threshold, review_threshold)

    def _exact_or_alias(self, key: str) -> CompanyMatch | None:
        if key in self._exact:
            exact = self._exact[key]
            if exact is None:
                return _ambiguous(EXACT, 100.0, None)
            return _matched(exact, EXACT, 100.0)
        if key in self._aliases:
            alias = self._aliases[key]
            if alias is None:
                return _ambiguous(ALIAS, 100.0, None)
            return _matched(alias, ALIAS, 100.0)
        return None

    def _slash_consensus(self, name: str) -> CompanyMatch | None:
        """Match a slash-joined name only when every part is one company."""
        if "/" not in name:
            return None
        parts = [part.strip() for part in name.split("/")]
        if len(parts) < 2:
            return None
        chosen: CompanyRecord | None = None
        method = EXACT
        for part in parts:
            if part == "":
                return None
            found = self._one_company(company_match_key(part))
            if found is None:
                return None
            company, part_method = found
            if chosen is None:
                chosen = company
            elif company_id_for(chosen.company_name) != company_id_for(
                company.company_name
            ):
                return None
            if part_method == ALIAS:
                method = ALIAS
        if chosen is None:
            return None
        return _matched(chosen, method, 100.0)

    def _one_company(self, key: str) -> tuple[CompanyRecord, str] | None:
        if key in self._exact:
            company = self._exact[key]
            if company is None:
                return None
            return company, EXACT
        if key in self._aliases:
            company = self._aliases[key]
            if company is None:
                return None
            return company, ALIAS
        return None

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

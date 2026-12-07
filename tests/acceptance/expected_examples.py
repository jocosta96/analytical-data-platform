"""Hand-written expected values for the eight source examples.

Amounts are ``amount * rate``, then ROUND_HALF_UP to an integer. A range uses
the midpoint before that rounding. Dates are the ISO value when the source is
``YYYY-MM-DD``; otherwise they are the pandas mixed parse with ``dayfirst=True``.
That parser falls through when the day-first month is impossible, so
``02/23/2023`` is 2023-02-23 and the date status is VALID. A bad date would
not clear a valid ARR. Match scores are literals: exact names are 100, and
the RapidFuzz ``WRatio`` of ``data robot`` against ``datarobot`` is
94.73684210526316.
"""

from dataclasses import dataclass
from datetime import date
from decimal import Decimal

USD_RATE = Decimal("1.0000000000")
EUR_RATE = Decimal("1.1000000000")
GBP_RATE = Decimal("1.2700000000")
JPY_RATE = Decimal("0.0066666667")

SCALE_AI = "0dc8f791ab4b258e59ff9719187a5a707c0d0d653d3b61f8f42536dd866619d2"
DATAROBOT = "4a01fd8f06fe85aa4e435de142d8bba56fd65e433a95369179a7fd2fd5c5b225"
MONGODB = "1cc9a79bdaf09793062750a17e559d40d5c0f1372cc859f67fe1081e6bc8a307"
CLOUDFLARE = "738e22f0acab814cc0c6a9dfdd1c6a193ea278e48b07f070784d608243e68d8c"
DATABRICKS = "2dc010636b9dce91b7328ecb3d287ef6245c96281f1ebf37071210a6ef829000"
NVIDIA = "8d4321d936320802386311d254c4af52951abb880b47fb077edf3d89c150b289"

# £244,094,488 * 1.27 = 309999999.76, which rounds to 310000000.
GBP_ARR = 310_000_000
# €1,254,545,455 * 1.10 = 1380000000.5, which rounds to 1380000001.
EUR_LARGE_ARR = 1_380_000_001
# €163,636,364 * 1.10 = 180000000.4, which rounds to 180000000.
EUR_SMALL_ARR = 180_000_000
# ¥360,000,000,000 / 150 = 2400000000.
JPY_ARR = 2_400_000_000
# ($38475.0M + $42525.0M) / 2 = 40500000000.
NVIDIA_ARR = 40_500_000_000

# Review band is 85 inclusive and the accept threshold is 95.
DATA_ROBOT_FUZZY_SCORE = 94.73684210526316
XAI_FUZZY_SCORE = 72.0


@dataclass(frozen=True)
class SourceExample:
    """Business columns for one copied source row."""

    article_id: str
    company_name: str
    published_date: str
    parsed_date: date
    date_status: str
    category: str
    normalized_category: str
    revenue: str
    arr_usd: int | None
    revenue_status: str
    currency: str | None
    conversion_rate: Decimal | None
    match_status: str
    match_method: str | None
    match_score: float
    company_id: str | None
    company_age: int | None
    company_size: str | None
    is_ai_related: bool
    in_fact: bool
    arr_dead_letter: str | None
    unresolved_reason: str | None
    ai_export: bool


EXAMPLES: tuple[SourceExample, ...] = (
    SourceExample(
        article_id="ART0001",
        company_name="Scale AI",
        published_date="21 Feb 2020",
        parsed_date=date(2020, 2, 21),
        date_status="VALID",
        category="Financial Technology",
        normalized_category="FINTECH",
        revenue="",
        arr_usd=None,
        revenue_status="MISSING",
        currency=None,
        conversion_rate=None,
        match_status="MATCHED",
        match_method="EXACT",
        match_score=100.0,
        company_id=SCALE_AI,
        company_age=17,
        company_size="Medium",
        is_ai_related=False,
        in_fact=False,
        arr_dead_letter="MISSING_ARR",
        unresolved_reason=None,
        ai_export=False,
    ),
    SourceExample(
        article_id="ART0002",
        company_name="DataRobot",
        published_date="02/23/2023",
        parsed_date=date(2023, 2, 23),
        date_status="VALID",
        category="Software",
        normalized_category="SAAS_SOFTWARE",
        revenue="£244,094,488",
        arr_usd=GBP_ARR,
        revenue_status="VALID",
        currency="GBP",
        conversion_rate=GBP_RATE,
        match_status="MATCHED",
        match_method="EXACT",
        match_score=100.0,
        company_id=DATAROBOT,
        company_age=11,
        company_size="Medium",
        is_ai_related=False,
        in_fact=True,
        arr_dead_letter=None,
        unresolved_reason=None,
        ai_export=False,
    ),
    SourceExample(
        article_id="ART0010",
        company_name="MongoDB",
        published_date="2022-11-05",
        parsed_date=date(2022, 11, 5),
        date_status="VALID",
        category="Finance",
        normalized_category="FINTECH",
        revenue="€1,254,545,455",
        arr_usd=EUR_LARGE_ARR,
        revenue_status="VALID",
        currency="EUR",
        conversion_rate=EUR_RATE,
        match_status="MATCHED",
        match_method="EXACT",
        match_score=100.0,
        company_id=MONGODB,
        company_age=14,
        company_size="Medium",
        is_ai_related=False,
        in_fact=True,
        arr_dead_letter=None,
        unresolved_reason=None,
        ai_export=False,
    ),
    SourceExample(
        article_id="ART0012",
        company_name="Cloudflare",
        published_date="12/26/2022",
        parsed_date=date(2022, 12, 26),
        date_status="VALID",
        category="Cloud Computing",
        normalized_category="CLOUD",
        revenue="N/A",
        arr_usd=None,
        revenue_status="UNDISCLOSED",
        currency=None,
        conversion_rate=None,
        match_status="MATCHED",
        match_method="EXACT",
        match_score=100.0,
        company_id=CLOUDFLARE,
        company_age=24,
        company_size="Small",
        is_ai_related=False,
        in_fact=False,
        arr_dead_letter="INVALID_ARR",
        unresolved_reason=None,
        ai_export=False,
    ),
    SourceExample(
        article_id="ART0021",
        company_name="Databricks",
        published_date="03 Oct 2023",
        parsed_date=date(2023, 10, 3),
        date_status="VALID",
        category="Data Analytics",
        normalized_category="DATA_ANALYTICS",
        revenue="¥360,000,000,000",
        arr_usd=JPY_ARR,
        revenue_status="VALID",
        currency="JPY",
        conversion_rate=JPY_RATE,
        match_status="MATCHED",
        match_method="EXACT",
        match_score=100.0,
        company_id=DATABRICKS,
        company_age=20,
        company_size="Medium",
        is_ai_related=False,
        in_fact=True,
        arr_dead_letter=None,
        unresolved_reason=None,
        ai_export=False,
    ),
    SourceExample(
        article_id="ART0036",
        company_name="NVIDIA",
        published_date="05 Sep 2023",
        parsed_date=date(2023, 9, 5),
        date_status="VALID",
        category="AI/ML",
        normalized_category="AI_ML",
        revenue="$38475.0M - $42525.0M",
        arr_usd=NVIDIA_ARR,
        revenue_status="VALID",
        currency="USD",
        conversion_rate=USD_RATE,
        match_status="MATCHED",
        match_method="EXACT",
        match_score=100.0,
        company_id=NVIDIA,
        company_age=6,
        company_size="Medium",
        is_ai_related=True,
        in_fact=True,
        arr_dead_letter=None,
        unresolved_reason=None,
        ai_export=True,
    ),
    SourceExample(
        article_id="ART0545",
        company_name="xAI",
        published_date="10-28-2024",
        parsed_date=date(2024, 10, 28),
        date_status="VALID",
        category="Cloud Computing",
        normalized_category="CLOUD",
        revenue="€163,636,364",
        arr_usd=EUR_SMALL_ARR,
        revenue_status="VALID",
        currency="EUR",
        conversion_rate=EUR_RATE,
        match_status="UNMATCHED",
        match_method=None,
        match_score=XAI_FUZZY_SCORE,
        company_id=None,
        company_age=None,
        company_size=None,
        is_ai_related=False,
        in_fact=True,
        arr_dead_letter=None,
        unresolved_reason="UNMATCHED",
        ai_export=False,
    ),
    SourceExample(
        article_id="ART0566",
        company_name="Data Robot",
        published_date="03-09-2023",
        parsed_date=date(2023, 9, 3),
        date_status="VALID",
        category="AI & ML",
        normalized_category="AI_ML",
        revenue="£244,094,488",
        arr_usd=GBP_ARR,
        revenue_status="VALID",
        currency="GBP",
        conversion_rate=GBP_RATE,
        match_status="AMBIGUOUS",
        match_method="FUZZY",
        match_score=DATA_ROBOT_FUZZY_SCORE,
        company_id=None,
        company_age=None,
        company_size=None,
        is_ai_related=True,
        in_fact=True,
        arr_dead_letter=None,
        unresolved_reason="AMBIGUOUS",
        ai_export=True,
    ),
)

EXAMPLES_BY_ID = {example.article_id: example for example in EXAMPLES}

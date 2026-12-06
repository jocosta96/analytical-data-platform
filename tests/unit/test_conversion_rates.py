from decimal import Decimal

import pytest

from analytical_data_platform.rules.conversion_rates import currency_rates_from_rows


def test_currency_rates_from_rows_uses_dividend_over_divisor() -> None:
    rates = currency_rates_from_rows(
        {
            "USD_USD": (1.0, 1.0),
            "EUR_USD": (1.10, 1.0),
            "GBP_USD": (1.27, 1.0),
            "JPY_USD": (1.0, 150.0),
        }
    )

    assert rates["USD"] == Decimal(1)
    assert rates["EUR"] == Decimal("1.1")
    assert rates["JPY"] == Decimal(1) / Decimal(150)
    assert 244_094_488 * rates["GBP"] == Decimal("309999999.76")


def test_currency_rates_from_rows_require_supported_currencies() -> None:
    with pytest.raises(ValueError, match="missing currencies"):
        currency_rates_from_rows({"USD_USD": (1.0, 1.0)})
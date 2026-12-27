"""The curated symbol table and the week-span conversion."""
from datetime import time

import pytest

from pynecore.core.syminfo import SymInfoInterval, SymInfoSession
from pynecore_biquote.symbols import (
    SessionSpan,
    load_symbol_table,
    measure_decimals,
    quote_decimals_from_mids,
    week_spans_to_session,
)


def __test_a_session_across_midnight_stays_one_interval__():
    spans = (SessionSpan(6, time(17, 0), 0, time(17, 0)), SessionSpan(0, time(18, 0), 1, time(17, 0)))
    opening, starts, ends = week_spans_to_session(spans)
    assert opening == [SymInfoInterval(6, time(17, 0), time(17, 0)), SymInfoInterval(0, time(18, 0), time(17, 0))]
    assert starts == [SymInfoSession(6, time(17, 0)), SymInfoSession(0, time(18, 0))]
    assert ends == [SymInfoSession(0, time(17, 0)), SymInfoSession(1, time(17, 0))]


def __test_a_span_inside_one_day_is_one_interval__():
    opening, _, _ = week_spans_to_session((SessionSpan(0, time(1, 0), 0, time(11, 0)),))
    assert opening == [SymInfoInterval(0, time(1, 0), time(11, 0))]


def __test_a_span_longer_than_a_day_is_refused__():
    with pytest.raises(ValueError):
        week_spans_to_session((SessionSpan(6, time(17, 0), 4, time(17, 0)),))


def __test_the_price_grid_is_the_finest_decimal_of_the_series__():
    assert measure_decimals([1.0883, 1.08835, 1.1]) == 5
    assert measure_decimals([25464.9, 25466.0]) == 1
    assert measure_decimals([]) == 0
    assert measure_decimals([100.0]) == 1


def __test_the_quote_grid_is_one_decimal_less_than_the_mids__():
    assert quote_decimals_from_mids([1.088325, 1.0883]) == 5
    assert quote_decimals_from_mids([25466.85, 25467.0]) == 1
    assert quote_decimals_from_mids([]) == 0


def __test_the_packaged_table_is_consistent__():
    table = load_symbol_table()
    assert table.symbols
    for name, entry in table.symbols.items():
        assert entry.profile in table.profiles, name
        assert entry.pricescale == round(1 / entry.mintick), name
        assert entry.currency and entry.description, name
        week_spans_to_session(table.profiles[entry.profile].spans)


def __test_the_majors_and_the_dax_carry_the_measured_values__():
    table = load_symbol_table()
    eurusd, de30 = table.symbols['EURUSD'], table.symbols['DE30']
    assert (eurusd.type, eurusd.currency, eurusd.basecurrency, eurusd.pricescale) == (
        'forex', 'USD', 'EUR', 100000)
    assert (de30.type, de30.currency, de30.pricescale) == ('index', 'EUR', 10)


def __test_a_share_has_the_exchange_hours_on_its_daily_chart_only__():
    table = load_symbol_table()
    nvda = table.symbols['NVDA']
    assert (nvda.type, nvda.currency, nvda.pricescale) == ('stock', 'USD', 100)
    assert table.profile_of(nvda, daily=False).spans[0] == SessionSpan(6, time(21, 0), 0, time(20, 0))
    assert table.profile_of(nvda, daily=True).spans[0] == SessionSpan(0, time(9, 30), 0, time(16, 0))
    assert table.profile_of(table.symbols['ABT'], daily=False) == table.profile_of(nvda, daily=True)

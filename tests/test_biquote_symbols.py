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


def __test_a_span_across_midnights_splits_into_one_interval_per_local_day__():
    spans = (SessionSpan(6, time(17, 0), 4, time(17, 0)),)  # Sunday 17:00 -> Friday 17:00
    opening, starts, ends = week_spans_to_session(spans)
    assert opening[0] == SymInfoInterval(6, time(17, 0), time(23, 59, 59))
    assert opening[1:5] == [SymInfoInterval(day, time(0, 0), time(23, 59, 59)) for day in range(4)]
    assert opening[5] == SymInfoInterval(4, time(0, 0), time(17, 0))
    assert len(opening) == 6


def __test_only_the_real_boundaries_of_a_span_are_session_markers__():
    spans = (SessionSpan(6, time(17, 0), 4, time(17, 0)),)
    _, starts, ends = week_spans_to_session(spans)
    assert starts == [SymInfoSession(6, time(17, 0))]
    assert ends == [SymInfoSession(4, time(17, 0))]


def __test_a_daily_break_makes_one_span_per_trading_day__():
    spans = (SessionSpan(0, time(18, 0), 1, time(17, 0)), SessionSpan(1, time(18, 0), 2, time(17, 0)))
    opening, starts, ends = week_spans_to_session(spans)
    assert [(i.day, i.start, i.end) for i in opening] == [
        (0, time(18, 0), time(23, 59, 59)), (1, time(0, 0), time(17, 0)),
        (1, time(18, 0), time(23, 59, 59)), (2, time(0, 0), time(17, 0))]
    assert len(starts) == len(ends) == 2


def __test_a_span_inside_one_day_is_one_interval__():
    opening, _, _ = week_spans_to_session((SessionSpan(0, time(1, 0), 0, time(11, 0)),))
    assert opening == [SymInfoInterval(0, time(1, 0), time(11, 0))]


def __test_a_span_ending_at_midnight_is_refused__():
    with pytest.raises(ValueError):
        week_spans_to_session((SessionSpan(0, time(1, 0), 1, time(0, 0)),))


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

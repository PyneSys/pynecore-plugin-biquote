"""Tick parsing and the forming-bar builder."""
import pytest

from pynecore_biquote.bars import Tick, TickBarBuilder, parse_tick
from pynecore_biquote.exceptions import BiquoteError
from pynecore_biquote.rest import RestBar

MINUTE = 60_000
T0 = 1_796_074_560_000  # 2026-11-30 21:36:00 UTC


def _tick(offset_s: float, mid: float) -> Tick:
    return Tick('EURUSD', int(T0 + offset_s * 1000), mid)


def __test_a_tick_uses_the_mid_the_service_sends__():
    tick = parse_tick({"symbol": "EURUSD", "bid": 1.0883, "ask": 1.0885, "mid": 1.0884,
                       "timestamp": "2026-11-30T21:36:07Z"})
    assert tick == Tick('EURUSD', T0 + 7000, 1.0884)


def __test_a_tick_without_a_mid_falls_back_to_the_bid_ask_average__():
    tick = parse_tick({"symbol": "DE30", "bid": 100.0, "ask": 100.4, "timestamp": "2026-11-30T21:36:00Z"})
    assert tick.mid == pytest.approx(100.2)


def __test_a_malformed_tick_is_an_error__():
    with pytest.raises(BiquoteError):
        parse_tick({"symbol": "EURUSD", "timestamp": "2026-11-30T21:36:00Z"})


def __test_quotes_of_one_slot_build_one_forming_bar__():
    builder = TickBarBuilder(MINUTE)
    assert builder.add_tick(_tick(1, 1.10))[-1].close == 1.10
    builder.add_tick(_tick(5, 1.12))
    builder.add_tick(_tick(9, 1.09))
    (forming,) = builder.add_tick(_tick(20, 1.11))
    assert (forming.timestamp, forming.open, forming.high, forming.low, forming.close) == (
        T0, 1.10, 1.12, 1.09, 1.11)
    assert forming.volume == 4
    assert not forming.is_closed


def __test_the_first_quote_of_a_new_slot_closes_the_previous_bar_first__():
    builder = TickBarBuilder(MINUTE)
    builder.add_tick(_tick(1, 1.10))
    builder.add_tick(_tick(30, 1.15))
    closed, forming = builder.add_tick(_tick(61, 1.20))
    assert closed.is_closed and closed.timestamp == T0
    assert (closed.open, closed.high, closed.close, closed.volume) == (1.10, 1.15, 1.15, 2)
    assert not forming.is_closed and forming.timestamp == T0 + MINUTE
    assert (forming.open, forming.volume) == (1.20, 1)


def __test_a_quote_older_than_the_forming_bar_is_ignored__():
    builder = TickBarBuilder(MINUTE)
    builder.add_tick(_tick(61, 1.20))
    assert builder.add_tick(_tick(10, 1.00)) == []


def __test_a_seeded_bar_keeps_its_open_high_and_low__():
    builder = TickBarBuilder(MINUTE)
    builder.seed(RestBar(T0, 1.10, 1.14, 1.08, 1.11, 30, True))
    (forming,) = builder.add_tick(_tick(40, 1.12))
    assert (forming.open, forming.high, forming.low, forming.close, forming.volume) == (
        1.10, 1.14, 1.08, 1.12, 31)


def __test_a_seeded_slot_is_not_closed_by_the_stream_but_the_next_one_is__():
    builder = TickBarBuilder(MINUTE)
    builder.seed(RestBar(T0, 1.10, 1.14, 1.08, 1.11, 30, True))
    seeded_end, forming = builder.add_tick(_tick(61, 1.20))
    assert not seeded_end.is_closed and seeded_end.timestamp == T0
    assert not forming.is_closed and forming.timestamp == T0 + MINUTE
    closed, _ = builder.add_tick(_tick(121, 1.21))
    assert closed.is_closed and closed.timestamp == T0 + MINUTE


def __test_slots_up_to_the_floor_are_skipped__():
    builder = TickBarBuilder(MINUTE)
    builder.skip_through(T0)
    assert builder.add_tick(_tick(30, 1.10)) == []
    (forming,) = builder.add_tick(_tick(65, 1.11))
    assert forming.timestamp == T0 + MINUTE


def __test_slots_lie_on_the_utc_grid__():
    day = 24 * 3600 * 1000
    assert TickBarBuilder(4 * 3600 * 1000).slot_open(1_796_074_560_000) == 1_796_068_800_000
    assert TickBarBuilder(day).slot_open(1_796_074_560_000) == 1_795_996_800_000

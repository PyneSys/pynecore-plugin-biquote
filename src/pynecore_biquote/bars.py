"""Tick parsing and the forming-bar builder of the live stream.

The hub delivers quotes, not bars. The forming bar is built from the quote's
**mid** price, the same price the REST bars are built from, so the stream and
the history sit on one scale and an indicator warmed up on history does not jump
when the live part starts.

The builder only produces the *forming* bar and the stream's own close of it. The
final value of a closed bar is the REST bar of the same slot: the quotes carry a
one-second timestamp resolution and the stream can miss a quote, so the framework
takes the closed bar from the history (:meth:`~pynecore_biquote.provider.Biquote.backfill_closed_bars`)
and uses the builder's close only as a stand-in.
"""
from typing import NamedTuple

from pynecore.types.ohlcv import OHLCV

from .exceptions import BiquoteError
from .helpers import parse_wire_time
from .rest import RestBar


class Tick(NamedTuple):
    """One quote of the hub.

    :ivar symbol: The Biquote symbol name.
    :ivar time_ms: Quote time, Unix milliseconds. The service stamps whole seconds.
    :ivar mid: The mid price, ``(bid + ask) / 2``.
    """
    symbol: str
    time_ms: int
    mid: float


def parse_tick(payload: dict) -> Tick:
    """Build a :class:`Tick` from a ``ReceiveTick`` argument.

    :param payload: The decoded tick object.
    :raises BiquoteError: If the quote lacks a symbol, a time or a price.
    """
    try:
        if 'mid' in payload:
            mid = float(payload['mid'])
        else:
            mid = (float(payload['bid']) + float(payload['ask'])) / 2
        return Tick(str(payload['symbol']), parse_wire_time(payload['timestamp']), mid)
    except (KeyError, TypeError, ValueError) as exc:
        raise BiquoteError(f"Malformed Biquote tick {payload!r}: {exc}") from exc


class TickBarBuilder:
    """Builds the forming bar of one timeframe from a quote stream.

    Bar slots lie on the UTC grid of the timeframe (``1d`` bars open at 00:00 UTC,
    ``4h`` bars at 00, 04, 08 ... UTC), which is how the service cuts its bars.
    """

    def __init__(self, timeframe_ms: int) -> None:
        """
        :param timeframe_ms: Bar length in milliseconds.
        """
        self._timeframe_ms = timeframe_ms
        self._floor: int | None = None
        self._seeded_slot: int | None = None
        self._open_time: int | None = None
        self._open = 0.0
        self._high = 0.0
        self._low = 0.0
        self._close = 0.0
        self._volume = 0.0

    def slot_open(self, time_ms: int) -> int:
        """Open time of the bar slot a moment falls in."""
        return time_ms - time_ms % self._timeframe_ms

    def seed(self, bar: RestBar) -> None:
        """Start from the history's forming bar, so a stream that joined mid-bar
        still carries that bar's open, high and low.

        The stream gives no way to tell which of the quotes it delivered around the
        seed the REST bar already counted, so the seeded bar's tick count is only
        approximate. Its end is therefore not emitted as a close but as the slot's
        last forming update: the provider reads the closed bar from the history
        (:meth:`~pynecore_biquote.provider.Biquote._close_seeded_slot`).

        :param bar: The forming bar the REST API reported.
        """
        self._seeded_slot = bar.timestamp
        self._open_time = bar.timestamp
        self._open = bar.open
        self._high = bar.high
        self._low = bar.low
        self._close = bar.close
        self._volume = bar.tick_volume

    def skip_through(self, slot_open: int) -> None:
        """Ignore every quote of a slot up to and including this one.

        The hub replays the last known quote on subscription. When the market is
        closed that quote belongs to a slot the history already holds as a closed
        bar, and building a forming bar from it would overwrite that bar.

        :param slot_open: Open time of the newest bar the history holds as closed.
        """
        self._floor = slot_open

    def add_tick(self, tick: Tick) -> list[OHLCV]:
        """Fold a quote into the bar.

        :param tick: The quote.
        :return: The bars to emit, in order: the previous slot's bar when the quote
            opens a new slot (closed, or a final forming update for a seeded slot,
            see :meth:`seed`), then the forming bar. Empty for a quote older than
            the forming bar's slot.
        """
        slot = self.slot_open(tick.time_ms)
        emitted: list[OHLCV] = []
        if self._floor is not None and slot <= self._floor:
            return emitted
        if self._open_time is None:
            self._start(slot, tick.mid)
        elif slot < self._open_time:
            return emitted
        elif slot > self._open_time:
            emitted.append(self._snapshot(is_closed=self._open_time != self._seeded_slot))
            self._start(slot, tick.mid)
        else:
            self._high = max(self._high, tick.mid)
            self._low = min(self._low, tick.mid)
            self._close = tick.mid
            self._volume += 1
        emitted.append(self._snapshot(is_closed=False))
        return emitted

    def _start(self, slot: int, price: float) -> None:
        self._open_time = slot
        self._open = self._high = self._low = self._close = price
        self._volume = 1

    def _snapshot(self, *, is_closed: bool) -> OHLCV:
        assert self._open_time is not None
        return OHLCV(self._open_time, self._open, self._high, self._low, self._close,
                     self._volume, is_closed=is_closed)

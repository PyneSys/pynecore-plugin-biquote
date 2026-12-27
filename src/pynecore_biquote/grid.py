"""Where a bar of the chart starts and ends, and what it is built from.

Biquote cuts its 4-hour and daily bars by the UTC clock. TradingView cuts them by the
market's trading day: a forex day runs from 17:00 to 17:00 New York, a week has five of
them, and the evening the market opens on Sunday is a part of Monday. The runtime reads
the calendar the same way, so a UTC day would be taken for the day before. The plugin
therefore builds these two timeframes from the hourly bars. Measured on EURUSD over 937
days, the closes built so differ from TradingView's by 1.9% of a day's range; those of the
UTC days differ by 6.7%.

Biquote keeps about seven trading days of hourly bars and 500 daily ones. What is older
than the hourly bars comes from the service's own bars, each UTC day standing for the
trading day it covers most of (:func:`join_history`).

US shares are the exception: they keep Biquote's own bars, as TradingView's daily bar of a
share has the exchange's hours only and starts at 09:30, which hourly bars cannot tell. Their
daily bars are stamped with that open.
"""
from datetime import UTC, date, datetime, timedelta
from typing import NamedTuple, Protocol
from zoneinfo import ZoneInfo

from pynecore.core.resampler import (
    Resampler,
    overnight_opens,
    scheduled_day_open_sec,
    trading_day,
    trading_day_end_sec,
)
from pynecore.core.syminfo import SymInfo
from pynecore.lib.timeframe import in_seconds

from .rest import RestBar

HOUR_MS = 3_600_000
DAY_MS = 24 * HOUR_MS
HOURLY = '1h'
DAILY = '1D'
#: Timeframes the service cuts by the UTC clock and TradingView by the trading day
SESSION_TIMEFRAMES = ('240', DAILY)


class Slot(NamedTuple):
    """The time of one bar, Unix milliseconds.

    :ivar open: The bar's timestamp.
    :ivar start: From when a service bar is a part of it.
    :ivar end: When it is over.
    """
    open: int
    start: int
    end: int


class BarGrid(Protocol):
    """The bars of one symbol and timeframe."""
    #: The Biquote interval the bars are built from
    interval: str | None
    #: The most service bars one bar is built from
    sources: int

    def slot(self, time_ms: int) -> Slot:
        """The bar a moment falls in."""
        ...


class ClockGrid:
    """Bars as the service cuts them, on the UTC clock."""
    interval: str | None = None
    sources = 1

    def __init__(self, timeframe_ms: int) -> None:
        """
        :param timeframe_ms: Bar length in milliseconds.
        """
        self._timeframe_ms = timeframe_ms

    def slot(self, time_ms: int) -> Slot:
        """The bar a moment falls in."""
        start = time_ms - time_ms % self._timeframe_ms
        return Slot(start, start, start + self._timeframe_ms)


class TradingDay(NamedTuple):
    """One trading day, Unix milliseconds.

    :ivar start: From when a bar of the service belongs to it: halfway through the break before it.
    :ivar open: When its first session opens.
    :ivar end: When its last session ends.
    """
    start: int
    open: int
    end: int


class _Calendar:
    """The trading days of a symbol, as the runtime reads them from its symbol info."""

    def __init__(self, syminfo: SymInfo) -> None:
        self.tz = ZoneInfo(syminfo.timezone)
        self.hours = syminfo.opening_hours
        self.starts = syminfo.session_starts
        self._overnight = overnight_opens(self.hours, self.starts)

    def _hours_of(self, day: date) -> tuple[int, int] | None:
        """The scheduled open and end of a date's trading day; ``None`` for a date without one."""
        opened = scheduled_day_open_sec(day, self.tz, self.starts, self._overnight)
        end = trading_day_end_sec(day, self.tz, self.hours)
        return None if opened is None or end is None else (opened * 1000, end * 1000)

    def day_at(self, time_ms: int) -> TradingDay | None:
        """The trading day a moment belongs to.

        The table states one week for the whole year, but a market of another region opens and
        closes an hour earlier or later in New York when only one of them is on summer time. A
        moment outside the hours belongs to the trading day nearest to it, so such an hour
        never becomes a day of its own.
        """
        around = trading_day(time_ms // 1000, self.tz, self._overnight)
        before: tuple[int, int] | None = None
        before_start = 0
        for days in range(-4, 5):
            hours = self._hours_of(around + timedelta(days=days))
            if hours is None:
                continue
            start = hours[0] if before is None else (before[1] + hours[0] + 1) // 2
            if before is not None and time_ms < start:
                return TradingDay(before_start, *before)
            before, before_start = hours, start
        return None

    def open_of_utc_day(self, start_ms: int) -> int:
        """The open of the trading day a UTC day stands for: that of its own date, or of the
        next trading day for a day without one (forex opens on Sunday, for Monday)."""
        day = datetime.fromtimestamp(start_ms / 1000, UTC).date()
        for later in range(7):
            opened = scheduled_day_open_sec(day + timedelta(days=later), self.tz, self.starts, self._overnight)
            if opened is not None:
                return opened * 1000
        return start_ms


class StampedDayGrid:
    """The service's own daily bars, each stamped with the open of its trading day."""
    interval: str | None = None
    sources = 1

    def __init__(self, syminfo: SymInfo) -> None:
        self._calendar = _Calendar(syminfo)

    def slot(self, time_ms: int) -> Slot:
        """The bar a moment falls in."""
        start = time_ms - time_ms % DAY_MS
        return Slot(self._calendar.open_of_utc_day(start), start, start + DAY_MS)


class SessionGrid:
    """4-hour and daily bars cut by the trading day, built from hourly bars."""
    interval: str | None = HOURLY
    # A bar of the last hour before the weekend is followed by one of the next session
    sources = 30

    def __init__(self, syminfo: SymInfo, timeframe: str) -> None:
        self._calendar = _Calendar(syminfo)
        self._resampler = Resampler.get_resampler(timeframe)
        self._timeframe_ms = int(in_seconds(timeframe)) * 1000
        self.daily = timeframe == DAILY
        self._last: Slot | None = None

    def slot(self, time_ms: int) -> Slot:
        """The bar a moment falls in."""
        last = self._last
        if last is not None and last.start <= time_ms < last.end:
            return last
        day = self._calendar.day_at(time_ms)
        if day is None:
            start = time_ms - time_ms % self._timeframe_ms
            return Slot(start, start, start + self._timeframe_ms)
        if self.daily:
            self._last = Slot(day.open, day.start, day.end)
            return self._last
        # An hour before the open or after the end is a part of the day's first or last bar
        inside = min(max(time_ms, day.open), day.end - 1)
        opened = self._resampler.get_bar_time(
            inside, tz=self._calendar.tz, session_starts=self._calendar.starts,
            opening_hours=self._calendar.hours)
        self._last = Slot(opened, day.start if opened == day.open else opened,
                          min(opened + self._timeframe_ms, day.end))
        return self._last

    def slot_of_service_bar(self, start_ms: int) -> Slot:
        """The time of a bar the service cut by the UTC clock: a daily one gets the open of
        the trading day it stands for, a 4-hour one keeps its own."""
        opened = self._calendar.open_of_utc_day(start_ms) if self.daily else start_ms
        return Slot(opened, start_ms, start_ms + self._timeframe_ms)


def grid_of(syminfo: SymInfo, timeframe: str) -> BarGrid:
    """The grid of a symbol's bars.

    :param syminfo: The symbol, with the trading hours of the timeframe.
    :param timeframe: The timeframe in TradingView's canonical format.
    """
    if syminfo.type == 'stock':
        if timeframe == DAILY:
            return StampedDayGrid(syminfo)
    elif timeframe in SESSION_TIMEFRAMES:
        return SessionGrid(syminfo, timeframe)
    return ClockGrid(int(in_seconds(timeframe)) * 1000)


def _merge(bar: RestBar | None, piece: RestBar, open_ms: int) -> RestBar:
    """Add a service bar to the bar it is a part of."""
    if bar is None:
        return piece._replace(timestamp=open_ms)
    return RestBar(open_ms, bar.open, max(bar.high, piece.high), min(bar.low, piece.low), piece.close,
                   bar.tick_volume + piece.tick_volume, piece.is_open)


def build_bars(source: list[RestBar], grid: BarGrid) -> list[RestBar]:
    """Build the bars of a grid from the service's bars.

    A bar is open as long as its last piece is, or pieces of it are still to come.

    :param source: Bars of the grid's interval, oldest first.
    :param grid: The bars to build.
    :return: The bars, oldest first.
    """
    built: list[RestBar] = []
    for index, piece in enumerate(source):
        slot = grid.slot(piece.timestamp)
        same = bool(built) and built[-1].timestamp == slot.open
        bar = _merge(built[-1] if same else None, piece, slot.open)
        if index == len(source) - 1 and grid.sources > 1:
            bar = bar._replace(is_open=piece.is_open or piece.timestamp + HOUR_MS < slot.end)
        if same:
            built[-1] = bar
        else:
            if built and grid.sources > 1:
                built[-1] = built[-1]._replace(is_open=False)
            built.append(bar)
    return built


def join_history(hourly: list[RestBar], service: list[RestBar], grid: SessionGrid) -> list[RestBar]:
    """The longest history of a session grid: the bars built from hourly ones, and before
    them the service's own.

    The first bar built from the hourly ones is left out when the hourly history starts in
    the middle of it and the service's own bars reach there.

    :param hourly: Hourly bars, oldest first.
    :param service: The service's bars of the timeframe, oldest first.
    :param grid: The bars to build.
    :return: The bars, oldest first.
    """
    built = build_bars(hourly, grid)
    if built and service and hourly[0].timestamp > built[0].timestamp and service[0].timestamp < hourly[0].timestamp:
        built = built[1:]
    first = built[0].timestamp if built else None
    older: list[RestBar] = []
    for bar in service:
        slot = grid.slot_of_service_bar(bar.timestamp)
        if first is not None and (slot.open >= first or (not grid.daily and slot.end > first)):
            break
        if older and older[-1].timestamp == slot.open:
            older[-1] = _merge(older[-1], bar, slot.open)
        else:
            older.append(bar._replace(timestamp=slot.open))
    return older + built

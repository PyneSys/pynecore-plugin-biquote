"""The Biquote provider: history download, symbol info and the live stream.

Biquote is a free market-data service (REST bars plus a SignalR quote stream) for
forex, indices, commodities and US shares. It is a data source only: there is no account and
no order routing, so a strategy trades on it in paper mode, with the fills
simulated by PyneCore's own broker emulator.

Three properties of the service shape this plugin:

* **Mid prices.** Bars, on the REST side and in the stream, are built from the
  mid of bid and ask. The paper fills therefore do not see the spread.
* **Short history.** Every interval keeps a fixed, short window of bars (a day or
  a few days of minutes, about a year and a half of daily bars). A warm-up reaches
  back no further, and the plugin says so when a request asked for more.
* **UTC days.** The service cuts its 4-hour and daily bars by the UTC clock, not by the
  trading day; :mod:`~pynecore_biquote.grid` builds them as TradingView does.
"""
import asyncio
import logging
from collections import deque
from collections.abc import Callable
from datetime import UTC, datetime
from time import monotonic, time as epoch_time

from pynecore.core.plugin import LiveProviderPlugin, override
from pynecore.core.plugin.provider import canonical_timeframe
from pynecore.core.syminfo import SymInfo
from pynecore.lib.timeframe import in_seconds
from pynecore.types.ohlcv import OHLCV

from .bars import Tick, TickBarBuilder, parse_tick
from .config import BiquoteConfig
from .exceptions import (
    BiquoteError,
    BiquoteSymbolError,
    BiquoteUnsupportedTimeframeError,
)
from .grid import DAILY, HOURLY, BarGrid, ClockGrid, SessionGrid, build_bars, grid_of, join_history
from .helpers import (
    HUB_SILENCE_LIMIT_S,
    HUB_WATCHDOG_TICK_S,
    HUB_URL,
    LISTED_TYPES,
    QUOTED_WITHIN_DAYS,
    REST_BAR_LIMIT,
    TARGET_SOURCES,
    TIMEFRAMES,
    TIMEFRAMES_INV,
    TYPES,
)
from .rest import BiquoteRest, RestBar
from .signalr import SignalRClient
from .symbols import (
    ALL_WEEK,
    SymbolEntry,
    load_symbol_table,
    quote_decimals_from_mids,
    week_spans_to_session,
)

logger = logging.getLogger(__name__)

# A REST bar is final once its slot has ended and the quotes still in flight had
# time to land. The service flips ``isOpen`` only when the first quote of the next
# slot arrives, so a quiet symbol's last bar stays "open" for minutes after the
# slot ended although nothing can change in it.
FINAL_BAR_GRACE_MS = 5000


def _wire_symbol(symbol: str) -> str:
    """The Biquote name of a symbol written with or without a TradingView prefix."""
    return symbol.rsplit(':', 1)[-1].upper()


def is_final_bar(bar: RestBar, timeframe_ms: int, now_ms: float) -> bool:
    """Whether a REST bar can no longer change.

    :param bar: The bar the REST API returned.
    :param timeframe_ms: Bar length in milliseconds.
    :param now_ms: The current time, Unix milliseconds.
    """
    return not bar.is_open or bar.timestamp + timeframe_ms + FINAL_BAR_GRACE_MS <= now_ms


def to_ohlcv(bar: RestBar, *, is_closed: bool) -> OHLCV:
    """Convert a REST bar; the tick count is the volume the feed has."""
    return OHLCV(bar.timestamp, bar.open, bar.high, bar.low, bar.close, bar.tick_volume,
                 is_closed=is_closed)


def _epoch_ms(moment: datetime) -> int:
    """Unix milliseconds of a datetime; a naive one is taken as UTC."""
    return int((moment if moment.tzinfo else moment.replace(tzinfo=UTC)).timestamp() * 1000)


class Biquote(LiveProviderPlugin[BiquoteConfig]):
    """Biquote market data plugin for PyneCore.

    Biquote (https://biquote.io) is a free market-data service for forex, stock
    index, commodity and US share CFD prices. It needs no account and no API key, so a script
    can run live on real market prices without opening a broker account.

    This is a data provider only: historical OHLCV download and live quote
    streaming. There is no broker side, so a strategy on this feed trades in
    paper mode and PyneCore's own broker emulator simulates the fills.

    Best suited to forward testing and live paper trading. Biquote keeps only a
    short window of bars per timeframe (about 300 one-minute bars, a week of
    hourly bars and roughly a year and a half of daily bars), so a backtest is
    short, and an indicator with a long period gets little warm-up on the
    intraday timeframes.

    What the feed is:

    - Mid prices: bars are built from the mid of bid and ask, so paper fills do
      not see the spread.
    - Tick volume: the feed has no traded volume; a bar's volume is the number of
      quotes it was built from.
    - Timeframes: 1, 5, 15, 30, 60, 240 minutes and 1D. The 240-minute and daily bars
      follow the trading day, as on TradingView (a forex day starts at 17:00 New York).
    - Symbols: forex pairs, indices, commodities and US shares by Biquote's own names
      (EURUSD, XAUUSD, DE30, US500, NVDA). A TradingView prefix on a forex or metal
      symbol (FX:EURUSD) is stripped; indices are mapped in the plugin's
      symbol_map setting, because a CFD is not the cash index.
    - Live bars are built from every quote of Biquote's streaming hub and match
      the service's own history bar for bar.

    The service is free and runs without a service-level agreement: it can
    change, slow down or stop at any time, and its prices are indicative.
    Market data by biquote.
    """

    plugin_name = "Biquote"

    Config = BiquoteConfig

    fetch_all_by_default = True

    # The stream and the history are one price feed, so a socket close carries the
    # history's values. The REST bar is still the authority: see backfill_closed_bars.
    stream_closes_match_history = True
    # A slot without a single quote has no bar in the history.
    history_has_idle_bars = False
    history_publish_lag = 6.0
    history_revises_before_lag = False

    def __init__(self, *, symbol: str | None = None, timeframe: str | None = None,
                 ohlcv_dir=None, config: BiquoteConfig | None = None):
        """
        :param symbol: The Biquote symbol, with or without a TradingView prefix
            (``EURUSD``, ``FX:EURUSD``).
        :param timeframe: The timeframe in TradingView format.
        :param ohlcv_dir: The directory to save OHLCV data.
        :param config: Pre-loaded :class:`BiquoteConfig`.
        """
        super().__init__(symbol=symbol, timeframe=timeframe, ohlcv_dir=ohlcv_dir, config=config)
        if self.symbol is not None:
            self.symbol = _wire_symbol(self.symbol)

        self._rest = BiquoteRest()
        self._grids: dict[str, BarGrid] = {}

        # Connection-scoped live state, rebuilt by every connect().
        self._hub: SignalRClient | None = None
        self._builder: TickBarBuilder | None = None
        self._seeded = False
        self._pending_ticks: list[Tick] = []
        self._closed_bars: deque[OHLCV | None] = deque()
        self._latest_snapshot: OHLCV | None = None
        self._data_ready: asyncio.Event | None = None
        self._watchdog_task: asyncio.Task | None = None
        # The seeded slot's close, read from the history once the slot ended, and
        # how many queued bars are handed out before it
        self._seeded_close: asyncio.Task[OHLCV] | None = None
        self._seeded_close_behind = 0

    # --- timeframes ---------------------------------------------------------

    @classmethod
    @override
    def to_exchange_timeframe(cls, timeframe: str) -> str:
        """Convert a TradingView timeframe to a Biquote interval."""
        try:
            return TIMEFRAMES[canonical_timeframe(timeframe)]
        except (KeyError, ValueError):
            raise BiquoteUnsupportedTimeframeError(
                f"Biquote has no {timeframe!r} bars. Supported timeframes: "
                f"{', '.join(TIMEFRAMES)}") from None

    @classmethod
    @override
    def to_tradingview_timeframe(cls, timeframe: str) -> str:
        """Convert a Biquote interval to a TradingView timeframe."""
        try:
            return TIMEFRAMES_INV[timeframe.lower()]
        except KeyError:
            raise BiquoteUnsupportedTimeframeError(
                f"Invalid Biquote interval: {timeframe!r}") from None

    # --- symbols ------------------------------------------------------------

    @override
    def normalize_symbol(self, symbol: str) -> str:
        """Strip a TradingView prefix: ``FX:EURUSD`` becomes ``EURUSD``."""
        return _wire_symbol(symbol)

    @override
    def resolve_symbol(self, pine_key: str) -> str:
        """Translate a Pine symbol: the ``symbol_map`` first, then the prefix strip.

        Indices have no automatic match, because a CFD is not the cash index
        (``TVC:DEU40`` is not ``DE30``): map them in ``symbol_map``.
        """
        mapped = super().resolve_symbol(pine_key)
        return mapped if mapped != pine_key else _wire_symbol(pine_key)

    @override
    def get_list_of_symbols(self, *args, search_term: str | None = None) -> list[str]:
        """The curated forex, index, commodity and share symbols quoted in the last week.

        A symbol of the service that the curated table does not list (crypto, the
        aggregator feeds) is left out: it has no measured price grid or trading hours.

        :param search_term: Keep only symbols whose name or description contains it.
        """
        curated = load_symbol_table().symbols
        names: dict[str, str] = {}
        for symbol_type in LISTED_TYPES:
            for item in self._rest.symbols(symbol_type, QUOTED_WITHIN_DAYS):
                if item.get('source') in TARGET_SOURCES and item['name'] in curated:
                    names[item['name']] = item.get('description', '')
        if search_term:
            needle = search_term.lower()
            return sorted(name for name, description in names.items()
                          if needle in name.lower() or needle in description.lower())
        return sorted(names)

    @override
    def update_symbol_info(self) -> SymInfo:
        """Symbol info from the curated table; an unlisted symbol falls back to the
        service's own metadata, with the price grid measured from its bars."""
        assert self.symbol is not None
        period = canonical_timeframe(self.timeframe) if self.timeframe else DAILY
        table = load_symbol_table()
        entry = table.symbols.get(self.symbol)
        if entry is None:
            entry = self._measured_entry(self.symbol)
            profile = ALL_WEEK
        else:
            profile = table.profile_of(entry, daily=period == DAILY)
        opening_hours, session_starts, session_ends = week_spans_to_session(profile.spans)
        return SymInfo(
            prefix='BIQUOTE',
            description=entry.description,
            ticker=entry.name,
            currency=entry.currency,
            basecurrency=entry.basecurrency,
            period=period,
            type=entry.type,
            volumetype='tick',
            mintick=entry.mintick,
            pricescale=entry.pricescale,
            minmove=1,
            pointvalue=entry.pointvalue,
            mincontract=0.0,
            timezone=profile.timezone,
            opening_hours=opening_hours,
            session_starts=session_starts,
            session_ends=session_ends,
        )

    def _measured_entry(self, name: str) -> SymbolEntry:
        """Build an entry for a symbol the curated table does not list."""
        meta = self._rest.symbol(name)
        bars = self._rest.ohlc(name, '1h')
        if not bars:
            raise BiquoteSymbolError(f"Biquote has no quotes for {name}")
        decimals = quote_decimals_from_mids([price for bar in bars
                                             for price in (bar.open, bar.high, bar.low, bar.close)])
        logger.warning(
            "%s is not in the curated Biquote symbol table: its price grid is measured "
            "(%d decimals), its trading hours are unknown and its currency (%s) is the "
            "service's own, which is not always right", name, decimals, meta.get('currency'))
        return SymbolEntry(
            name=name, type=TYPES.get(meta.get('type', ''), 'forex'),
            description=meta.get('description', name), currency=meta.get('currency', 'USD'),
            basecurrency=None, mintick=10.0 ** -decimals, pricescale=10 ** decimals,
            pointvalue=1.0, profile='unlisted')

    # --- history ------------------------------------------------------------

    def bar_grid(self) -> BarGrid:
        """Where the bars of the provider's symbol and timeframe start and end.

        A symbol the curated table does not list has no known trading day, so its bars
        stay as the service cuts them.
        """
        assert self.symbol is not None and self.timeframe is not None
        timeframe = canonical_timeframe(self.timeframe)
        grid = self._grids.get(timeframe)
        if grid is None:
            if self.symbol in load_symbol_table().symbols:
                grid = grid_of(self.update_symbol_info(), timeframe)
            else:
                grid = ClockGrid(int(in_seconds(timeframe)) * 1000)
            self._grids[timeframe] = grid
        return grid

    def _stored_bars(self, interval: str, from_ms: int | None, to_ms: int, page: int) -> list[RestBar]:
        """All bars the service keeps of an interval between two moments, oldest first."""
        assert self.symbol is not None
        found: dict[int, RestBar] = {}
        page_to = to_ms
        while True:
            chunk = self._rest.ohlc(self.symbol, interval, from_ms=from_ms, to_ms=page_to, limit=page)
            fresh = [bar for bar in chunk if bar.timestamp not in found]
            for bar in fresh:
                found[bar.timestamp] = bar
            if not fresh or len(chunk) < page:
                break
            page_to = chunk[0].timestamp - 1000
        return sorted(found.values(), key=lambda bar: bar.timestamp)

    @override
    def download_ohlcv(self, time_from: datetime, time_to: datetime,
                       on_progress: Callable[[datetime], None] | None = None,
                       limit: int | None = None, with_extra: bool = False):
        """Download the stored bars between ``time_from`` and ``time_to``.

        The service keeps a short fixed window per interval, and an earlier
        ``time_from`` is simply cut to it; the log says so. The forming bar is not
        written, so the first live update never repeats a stored timestamp.
        """
        assert self.symbol is not None and self.xchg_timeframe is not None
        timeframe_ms = int(in_seconds(self.timeframe)) * 1000
        now_ms = epoch_time() * 1000
        from_ms = None if time_from.year <= 1970 else _epoch_ms(time_from)
        to_ms = min(_epoch_ms(time_to), int(now_ms))
        page = limit or REST_BAR_LIMIT

        grid = self.bar_grid()
        if from_ms is not None:
            from_ms = grid.slot(from_ms).start
        stored = self._stored_bars(self.xchg_timeframe, from_ms, to_ms, page)
        if isinstance(grid, SessionGrid):
            built = join_history(self._stored_bars(HOURLY, from_ms, to_ms, page), stored, grid)
        else:
            built = build_bars(stored, grid)
        bars = [bar for bar in built if self._is_final(bar, now_ms) and bar.timestamp <= to_ms]
        if from_ms is not None and bars and bars[0].timestamp > from_ms + 2 * timeframe_ms:
            logger.warning(
                "Biquote keeps only %d %s bars of %s: the history starts at %s, not at the "
                "requested %s", len(bars), self.xchg_timeframe, self.symbol,
                datetime.fromtimestamp(bars[0].timestamp / 1000, UTC).strftime('%Y-%m-%d %H:%M'),
                datetime.fromtimestamp(from_ms / 1000, UTC).strftime('%Y-%m-%d %H:%M'))
        if bars:
            self.save_ohlcv_data([to_ohlcv(bar, is_closed=True) for bar in bars])
        if on_progress:
            on_progress(time_to)

    @override
    async def backfill_closed_bars(self, symbol: str, timeframe: str,
                                   since_ms: int) -> list[OHLCV]:
        """Closed bars after ``since_ms``, straight from the REST history."""
        grid = self.bar_grid()
        now_ms = epoch_time() * 1000
        bars = await self._rest.aohlc(symbol, grid.interval or self.to_exchange_timeframe(timeframe),
                                      from_ms=since_ms)
        return [to_ohlcv(bar, is_closed=True) for bar in build_bars(bars, grid)
                if bar.timestamp > since_ms and self._is_final(bar, now_ms)]

    def _is_final(self, bar: RestBar, now_ms: float) -> bool:
        """:func:`is_final_bar` of a bar built on the provider's grid."""
        return is_final_bar(bar, self.bar_grid().slot(bar.timestamp).end - bar.timestamp, now_ms)

    # --- live stream --------------------------------------------------------

    @override
    async def connect(self) -> None:
        """Open the hub, subscribe to the symbol and seed the forming bar.

        The subscription goes first and its quotes are held back: the REST call
        that follows reports the bar the stream joined in the middle of, and the
        held quotes are replayed onto it, so the forming bar carries its true open,
        high and low from the first update. Some held quotes may already be counted
        in that REST bar, so the seeded slot's close is not the stream's: once the
        slot ends, it is read from the history (:meth:`_close_seeded_slot`).
        """
        if self.symbol is None or self.timeframe is None or self.xchg_timeframe is None:
            raise RuntimeError("Biquote live streaming needs a symbol and a timeframe")
        grid = self.bar_grid()

        self._builder = TickBarBuilder(grid)
        self._seeded = False
        self._pending_ticks = []
        self._closed_bars = deque()
        self._latest_snapshot = None
        self._data_ready = asyncio.Event()
        self._seeded_close = None
        self._seeded_close_behind = 0

        hub = SignalRClient(HUB_URL, on_invocation=self._on_invocation, on_close=self._on_hub_close)
        self._hub = hub
        try:
            await hub.start()
            await hub.invoke('Subscribe', [self.symbol])

            latest = build_bars(await self._rest.aohlc(
                self.symbol, grid.interval or self.xchg_timeframe, limit=grid.sources), grid)
            if latest and latest[-1].is_open:
                self._builder.seed(latest[-1])
            elif latest:
                self._builder.skip_through(latest[-1].timestamp)
        except BaseException:
            await self.disconnect()
            raise
        self._seeded = True
        for tick in self._pending_ticks:
            self._ingest(tick)
        self._pending_ticks = []

        self._watchdog_task = asyncio.create_task(self._hub_watchdog_loop(hub))

    @override
    async def disconnect(self) -> None:
        """Close the hub and the REST client.

        Quote ingestion stops before the first await, so a quote the hub still
        delivers while it shuts down cannot start a history query that outlives
        the connection.
        """
        self._builder = None
        if self._watchdog_task is not None:
            self._watchdog_task.cancel()
            await asyncio.gather(self._watchdog_task, return_exceptions=True)
            self._watchdog_task = None
        seeded_close, self._seeded_close = self._seeded_close, None
        if seeded_close is not None:
            seeded_close.cancel()
            await asyncio.gather(seeded_close, return_exceptions=True)
        self._seeded_close_behind = 0
        hub, self._hub = self._hub, None
        if hub is not None:
            await hub.stop()
        await self._rest.aclose()
        self._seeded = False
        self._pending_ticks = []
        self._closed_bars = deque()
        self._latest_snapshot = None
        self._data_ready = None

    @property
    @override
    def is_connected(self) -> bool:
        """Whether the hub connection is up."""
        return self._hub is not None and self._hub.is_open

    @override
    async def watch_ohlcv(self, symbol: str, timeframe: str) -> OHLCV:
        """Wait for the next bar update: a close, or the forming bar's newest state.

        The closes are handed out first and in order, the seeded slot's close at
        its place among them once the history answered, so a newer forming
        snapshot can never overtake them.

        :raises ConnectionError: If the hub connection ended.
        """
        while True:
            ready = self._data_ready
            if ready is None:
                raise ConnectionError("Biquote live provider is not connected")
            seeded_close = self._seeded_close
            if seeded_close is not None and self._seeded_close_behind == 0:
                # asyncio.wait does not cancel the history query when this wait is
                # cancelled (the runner's read timeout)
                await asyncio.wait((seeded_close,))
                if seeded_close is self._seeded_close:
                    self._seeded_close = None
                    return seeded_close.result()
                continue
            if self._closed_bars:
                bar = self._closed_bars.popleft()
                if seeded_close is not None:
                    self._seeded_close_behind -= 1
                if bar is None:
                    raise ConnectionError("Biquote hub connection ended")
                return bar
            snapshot = self._latest_snapshot
            if snapshot is not None:
                self._latest_snapshot = None
                return snapshot
            ready.clear()
            await ready.wait()

    # --- hub callbacks ------------------------------------------------------

    def _on_invocation(self, target: str, arguments: list) -> None:
        """Route a server call; runs on the hub's receive loop, so it stays cheap."""
        if target == 'ReceiveTick' and arguments:
            payload = arguments[0]
            if payload.get('symbol') != self.symbol:
                return
            try:
                tick = parse_tick(payload)
            except BiquoteError as exc:
                logger.warning("Dropped a malformed Biquote quote: %s", exc)
                return
            if self._seeded:
                self._ingest(tick)
            else:
                self._pending_ticks.append(tick)

    def _ingest(self, tick: Tick) -> None:
        """Fold one quote into the forming bar and queue what it produced.

        Only the newest forming bar is coalesced into the snapshot; a close is
        queued in order. The seeded slot ends with a forming update instead of a
        close (see :meth:`~pynecore_biquote.bars.TickBarBuilder.seed`): its close
        is asked from the history (:meth:`_close_seeded_slot`), and handed out at
        this place in the queue.
        """
        builder = self._builder
        if builder is None:
            return
        bars = builder.add_tick(tick)
        for index, bar in enumerate(bars):
            if bar.is_closed:
                self._closed_bars.append(bar)
            elif index < len(bars) - 1:
                self._seeded_close = asyncio.create_task(self._close_seeded_slot(bar))
                self._seeded_close_behind = len(self._closed_bars)
            else:
                self._latest_snapshot = bar
        if self._data_ready is not None:
            self._data_ready.set()

    async def _close_seeded_slot(self, stream_bar: OHLCV) -> OHLCV:
        """The close of the seeded slot, read from the history.

        The stream has delivered the first quote of the next slot, which is what
        closes the slot's REST bar, so the history normally holds its final bar. A
        bar the history does not report as final (:func:`is_final_bar`, the test
        :meth:`backfill_closed_bars` applies, judged at the time the query is sent,
        since a late answer may carry an older snapshot) is not taken, and neither is the
        stream's own bar, whose tick count may include quotes the REST bar had
        already counted: the slot then ends with the stream's forming update, and
        its close is left to the framework's history recovery.

        :param stream_bar: The seeded slot's last forming state from the stream.
        :return: The slot's closed bar, or its last forming update when the
            history has no final bar of it yet.
        """
        assert self.symbol is not None and self.xchg_timeframe is not None
        assert self.timeframe is not None
        grid = self.bar_grid()
        now_ms = epoch_time() * 1000
        try:
            bars = build_bars(await self._rest.aohlc(
                self.symbol, grid.interval or self.xchg_timeframe,
                from_ms=grid.slot(stream_bar.timestamp).start), grid)
        except BiquoteError as exc:
            logger.warning("The history query for the first live bar of %s failed: %s",
                           self.symbol, exc)
            bars = []
        for bar in bars:
            if bar.timestamp == stream_bar.timestamp and self._is_final(bar, now_ms):
                return to_ohlcv(bar, is_closed=True)
        logger.warning(
            "The history has no final bar at %d for %s yet: the slot stays forming and "
            "its close is left to the history recovery", stream_bar.timestamp, self.symbol)
        return stream_bar

    def _on_hub_close(self, reason: BaseException | None) -> None:
        """The hub connection ended on its own: wake the waiting consumer."""
        logger.warning("Biquote hub connection ended: %s", reason or 'closed by the server')
        self._signal_connection_lost()

    def _signal_connection_lost(self) -> None:
        self._closed_bars.append(None)
        if self._data_ready is not None:
            self._data_ready.set()

    async def _hub_watchdog_loop(self, hub: SignalRClient) -> None:
        """End a connection whose transport went silent.

        The server pings every 15 s even when no quote flows, so a long silence is
        a half-open socket, not a quiet market. This is a periodic check, not a wait.
        """
        try:
            while hub.is_open:
                await asyncio.sleep(HUB_WATCHDOG_TICK_S)
                if monotonic() - hub.last_received <= HUB_SILENCE_LIMIT_S:
                    continue
                logger.warning("Biquote hub silent for %.0f s: forcing a reconnect",
                               monotonic() - hub.last_received)
                self._signal_connection_lost()
                await hub.stop()
                return
        except asyncio.CancelledError:
            pass

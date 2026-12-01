"""The live stream: seeding, quote folding, bar order, connection loss and the watchdog."""
import asyncio
from time import monotonic

import httpx
import pytest

from pynecore_biquote import provider as provider_module
from pynecore_biquote.config import BiquoteConfig
from pynecore_biquote.provider import Biquote
from pynecore_biquote.rest import BiquoteRest

MINUTE_MS = 60_000
OPEN_TS = 1_796_074_560_000  # 2026-11-30 21:36:00 UTC


def _wire_time(offset_s: float) -> str:
    from datetime import UTC, datetime
    return datetime.fromtimestamp(OPEN_TS / 1000 + offset_s, UTC).strftime('%Y-%m-%dT%H:%M:%SZ')


def _quote(offset_s: float, mid: float, symbol: str = 'EURUSD') -> list:
    return [{"symbol": symbol, "bid": mid, "ask": mid, "mid": mid, "timestamp": _wire_time(offset_s)}]


class FakeHub:
    """Stands in for the SignalR client; the test plays the server."""
    instances: list['FakeHub'] = []
    quotes_on_subscribe: list = []

    def __init__(self, hub_url, *, on_invocation, on_close, **kwargs) -> None:
        self.on_invocation = on_invocation
        self.on_close = on_close
        self.calls: list = []
        self._open = False
        self.last_received = monotonic()
        FakeHub.instances.append(self)

    @property
    def is_open(self) -> bool:
        return self._open

    async def start(self) -> None:
        self._open = True

    async def invoke(self, target: str, *arguments) -> None:
        self.calls.append((target, arguments))
        for quote in FakeHub.quotes_on_subscribe:
            self.on_invocation('ReceiveTick', quote)

    async def stop(self) -> None:
        self._open = False


def _rest_bars(forming: bool, volume: int = 10) -> dict:
    bar = {"openTime": "2026-11-30T21:36:00Z", "open": 1.10, "high": 1.14, "low": 1.08, "close": 1.11,
           "volume": 0, "tickVolume": volume, "isOpen": forming}
    return {"bars": [bar]}


@pytest.fixture(autouse=True)
def _fake_hub(monkeypatch):
    FakeHub.instances = []
    FakeHub.quotes_on_subscribe = []
    monkeypatch.setattr(provider_module, 'SignalRClient', FakeHub)


def _plugin(forming: bool = True) -> Biquote:
    """A provider whose history reports the bar forming to the seed query and closed
    to a later ``from`` query."""
    plugin = Biquote(symbol='EURUSD', timeframe='1', config=BiquoteConfig())
    transport = httpx.MockTransport(lambda request: httpx.Response(
        200, json=_rest_bars(forming and 'from' not in request.url.params)))
    plugin._rest = BiquoteRest('https://example.test/api', async_transport=transport)
    return plugin


async def _next(plugin: Biquote):
    return await asyncio.wait_for(plugin.watch_ohlcv('EURUSD', '1'), 1)


@pytest.mark.asyncio
async def __test_connect_subscribes_the_symbol_and_seeds_the_forming_bar__():
    plugin = _plugin()
    await plugin.connect()
    hub = FakeHub.instances[0]
    assert hub.calls == [('Subscribe', (['EURUSD'],))]
    assert plugin.is_connected

    hub.on_invocation('ReceiveTick', _quote(20, 1.12))
    bar = await _next(plugin)
    assert (bar.timestamp, bar.open, bar.high, bar.low, bar.close, bar.volume) == (
        OPEN_TS, 1.10, 1.14, 1.08, 1.12, 11)
    assert not bar.is_closed
    await plugin.disconnect()


@pytest.mark.asyncio
async def __test_quotes_that_arrive_during_the_subscription_are_replayed_onto_the_seed__():
    FakeHub.quotes_on_subscribe = [_quote(5, 1.20), _quote(9, 1.05)]
    plugin = _plugin()
    await plugin.connect()
    bar = await _next(plugin)
    assert (bar.open, bar.high, bar.low, bar.close) == (1.10, 1.20, 1.05, 1.05)
    await plugin.disconnect()


@pytest.mark.asyncio
async def __test_the_closed_bar_comes_before_the_next_forming_bar__():
    plugin = _plugin()
    await plugin.connect()
    hub = FakeHub.instances[0]
    hub.on_invocation('ReceiveTick', _quote(61, 1.15))
    hub.on_invocation('ReceiveTick', _quote(90, 1.16))
    hub.on_invocation('ReceiveTick', _quote(121, 1.17))
    seeded_close = await _next(plugin)
    closed = await _next(plugin)
    assert seeded_close.is_closed and seeded_close.timestamp == OPEN_TS
    forming = await _next(plugin)
    assert closed.is_closed and closed.timestamp == OPEN_TS + MINUTE_MS and closed.close == 1.16
    assert not forming.is_closed and forming.timestamp == OPEN_TS + 2 * MINUTE_MS
    await plugin.disconnect()


@pytest.mark.asyncio
async def __test_the_seeded_slot_is_closed_with_the_history_bar__():
    FakeHub.quotes_on_subscribe = [_quote(5, 1.12)]
    plugin = _plugin()
    await plugin.connect()
    hub = FakeHub.instances[0]
    hub.on_invocation('ReceiveTick', _quote(30, 1.13))
    hub.on_invocation('ReceiveTick', _quote(61, 1.15))
    seeded_close = await _next(plugin)
    forming = await _next(plugin)
    assert seeded_close.is_closed and seeded_close.timestamp == OPEN_TS
    assert (seeded_close.close, seeded_close.volume) == (1.11, 10)
    assert not forming.is_closed and forming.timestamp == OPEN_TS + MINUTE_MS
    await plugin.disconnect()


@pytest.mark.asyncio
async def __test_a_slow_history_answer_keeps_the_seeded_close_ahead_of_later_bars__():
    answer = asyncio.Event()

    async def respond(request: httpx.Request) -> httpx.Response:
        if 'from' in request.url.params:
            await answer.wait()
            return httpx.Response(200, json=_rest_bars(False))
        return httpx.Response(200, json=_rest_bars(True))

    plugin = Biquote(symbol='EURUSD', timeframe='1', config=BiquoteConfig())
    plugin._rest = BiquoteRest('https://example.test/api',
                               async_transport=httpx.MockTransport(respond))
    await plugin.connect()
    hub = FakeHub.instances[0]
    hub.on_invocation('ReceiveTick', _quote(61, 1.15))
    hub.on_invocation('ReceiveTick', _quote(121, 1.17))
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(plugin.watch_ohlcv('EURUSD', '1'), 0.05)
    answer.set()
    seeded_close = await _next(plugin)
    closed = await _next(plugin)
    forming = await _next(plugin)
    assert seeded_close.is_closed and seeded_close.timestamp == OPEN_TS
    assert closed.is_closed and closed.timestamp == OPEN_TS + MINUTE_MS
    assert not forming.is_closed and forming.timestamp == OPEN_TS + 2 * MINUTE_MS
    await plugin.disconnect()


@pytest.mark.asyncio
@pytest.mark.parametrize('history_status', [503, 200])
async def __test_without_a_final_history_bar_the_seeded_slot_stays_forming__(
        monkeypatch, history_status):
    """A failed query and a bar the history still reports open both leave the
    seeded slot to the framework's recovery instead of closing it."""
    def respond(request: httpx.Request) -> httpx.Response:
        if 'from' in request.url.params and history_status != 200:
            return httpx.Response(history_status)
        return httpx.Response(200, json=_rest_bars(True))

    monkeypatch.setattr(provider_module, 'epoch_time', lambda: OPEN_TS / 1000 + 61)
    FakeHub.quotes_on_subscribe = [_quote(5, 1.12)]
    plugin = Biquote(symbol='EURUSD', timeframe='1', config=BiquoteConfig())
    plugin._rest = BiquoteRest('https://example.test/api',
                               async_transport=httpx.MockTransport(respond))
    await plugin.connect()
    FakeHub.instances[0].on_invocation('ReceiveTick', _quote(61, 1.15))
    seeded_end = await _next(plugin)
    forming = await _next(plugin)
    assert not seeded_end.is_closed and seeded_end.timestamp == OPEN_TS
    assert (seeded_end.close, seeded_end.volume) == (1.12, 11)
    assert not forming.is_closed and forming.timestamp == OPEN_TS + MINUTE_MS
    await plugin.disconnect()


@pytest.mark.asyncio
async def __test_a_history_answer_delayed_past_the_grace_is_not_taken_as_final__(monkeypatch):
    """An open snapshot whose answer lands after the grace period is judged by the
    time the query was sent, as :meth:`~Biquote.backfill_closed_bars` judges it."""
    clock = [OPEN_TS / 1000 + 61]

    def respond(request: httpx.Request) -> httpx.Response:
        if 'from' in request.url.params:
            clock[0] = OPEN_TS / 1000 + 66
        return httpx.Response(200, json=_rest_bars(True))

    monkeypatch.setattr(provider_module, 'epoch_time', lambda: clock[0])
    FakeHub.quotes_on_subscribe = [_quote(5, 1.12)]
    plugin = Biquote(symbol='EURUSD', timeframe='1', config=BiquoteConfig())
    plugin._rest = BiquoteRest('https://example.test/api',
                               async_transport=httpx.MockTransport(respond))
    await plugin.connect()
    FakeHub.instances[0].on_invocation('ReceiveTick', _quote(61, 1.15))
    seeded_end = await _next(plugin)
    assert not seeded_end.is_closed and seeded_end.timestamp == OPEN_TS
    await plugin.disconnect()


@pytest.mark.asyncio
async def __test_a_quote_during_disconnect_starts_no_history_query__(monkeypatch):
    plugin = _plugin()
    await plugin.connect()
    hub = FakeHub.instances[0]
    stop = FakeHub.stop

    async def stop_with_a_late_quote(self) -> None:
        self.on_invocation('ReceiveTick', _quote(61, 1.15))
        await stop(self)

    monkeypatch.setattr(FakeHub, 'stop', stop_with_a_late_quote)
    await plugin.disconnect()
    assert not hub.is_open
    assert plugin._seeded_close is None
    assert not [task for task in asyncio.all_tasks()
                if task.get_coro().__qualname__ == 'Biquote._close_seeded_slot']


@pytest.mark.asyncio
async def __test_many_quotes_leave_one_forming_snapshot__():
    plugin = _plugin()
    await plugin.connect()
    hub = FakeHub.instances[0]
    for second in range(1, 30):
        hub.on_invocation('ReceiveTick', _quote(second, 1.10 + second / 1000))
    bar = await _next(plugin)
    assert bar.close == pytest.approx(1.129)
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(plugin.watch_ohlcv('EURUSD', '1'), 0.05)
    await plugin.disconnect()


@pytest.mark.asyncio
async def __test_quotes_of_other_symbols_are_ignored__():
    plugin = _plugin()
    await plugin.connect()
    FakeHub.instances[0].on_invocation('ReceiveTick', _quote(10, 9.99, symbol='GBPUSD'))
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(plugin.watch_ohlcv('EURUSD', '1'), 0.05)
    await plugin.disconnect()


@pytest.mark.asyncio
async def __test_a_closed_market_replay_does_not_rebuild_the_last_closed_bar__():
    plugin = _plugin(forming=False)
    await plugin.connect()
    hub = FakeHub.instances[0]
    hub.on_invocation('ReceiveTick', _quote(20, 1.30))
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(plugin.watch_ohlcv('EURUSD', '1'), 0.05)
    hub.on_invocation('ReceiveTick', _quote(65, 1.31))
    bar = await _next(plugin)
    assert bar.timestamp == OPEN_TS + MINUTE_MS and not bar.is_closed
    await plugin.disconnect()


@pytest.mark.asyncio
async def __test_a_lost_connection_ends_the_wait_with_a_connection_error__():
    plugin = _plugin()
    await plugin.connect()
    waiting = asyncio.create_task(plugin.watch_ohlcv('EURUSD', '1'))
    await asyncio.sleep(0)
    FakeHub.instances[0].on_close(None)
    with pytest.raises(ConnectionError):
        await asyncio.wait_for(waiting, 1)
    await plugin.disconnect()


@pytest.mark.asyncio
async def __test_a_silent_hub_is_cut_and_reported_as_a_lost_connection__(monkeypatch):
    monkeypatch.setattr(provider_module, 'HUB_WATCHDOG_TICK_S', 0.01)
    monkeypatch.setattr(provider_module, 'HUB_SILENCE_LIMIT_S', 0.05)
    plugin = _plugin()
    await plugin.connect()
    FakeHub.instances[0].last_received = monotonic() - 1
    with pytest.raises(ConnectionError):
        await asyncio.wait_for(plugin.watch_ohlcv('EURUSD', '1'), 1)
    assert not FakeHub.instances[0].is_open
    await plugin.disconnect()


@pytest.mark.asyncio
async def __test_every_connect_starts_from_a_clean_state__():
    plugin = _plugin()
    await plugin.connect()
    FakeHub.instances[0].on_invocation('ReceiveTick', _quote(61, 1.15))
    await plugin.disconnect()
    assert not plugin.is_connected

    await plugin.connect()
    assert len(FakeHub.instances) == 2
    FakeHub.instances[1].on_invocation('ReceiveTick', _quote(30, 1.12))
    bar = await _next(plugin)
    assert bar.timestamp == OPEN_TS and bar.open == 1.10
    await plugin.disconnect()


@pytest.mark.asyncio
async def __test_watching_before_connecting_is_a_connection_error__():
    with pytest.raises(ConnectionError):
        await _plugin().watch_ohlcv('EURUSD', '1')


@pytest.mark.asyncio
async def __test_a_failed_connect_leaves_nothing_open__(monkeypatch):
    async def refuse(self) -> None:
        raise ConnectionError('refused')

    monkeypatch.setattr(FakeHub, 'start', refuse)
    plugin = _plugin()
    with pytest.raises(ConnectionError):
        await plugin.connect()
    assert not plugin.is_connected
    assert plugin._data_ready is None

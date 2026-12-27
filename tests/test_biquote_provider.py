"""The provider: timeframes, symbols, symbol info, history download and backfill."""
import logging
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest

from pynecore_biquote import provider as provider_module
from pynecore_biquote.config import BiquoteConfig
from pynecore_biquote.exceptions import BiquoteUnsupportedTimeframeError
from pynecore_biquote.provider import Biquote, is_final_bar
from pynecore_biquote.rest import BiquoteRest, RestBar

MINUTE_MS = 60_000
# 2026-11-30 21:36:00 UTC, the forming bar of the fixtures
OPEN_TS = 1_796_074_560_000
NOW_MS = OPEN_TS + 30_000


def _bar(open_time: str, close: float, volume: int, is_open: bool = False) -> dict:
    return {"openTime": open_time, "open": round(close - 0.0001, 5), "high": round(close + 0.0002, 5),
            "low": round(close - 0.0002, 5), "close": close, "volume": 0, "tickVolume": volume,
            "isOpen": is_open}


# Newest first, the forming bar on top, the way the service answers
BARS = [
    _bar("2026-11-30T21:36:00Z", 1.0883, 39, True),
    _bar("2026-11-30T21:35:00Z", 1.0882, 33),
    _bar("2026-11-30T21:34:00Z", 1.0881, 34),
    _bar("2026-11-30T21:33:00Z", 1.0880, 40),
]


@pytest.fixture(autouse=True)
def _pinned_clock(monkeypatch):
    monkeypatch.setattr(provider_module, 'epoch_time', lambda: NOW_MS / 1000)


def _plugin(tmp_path: Path | None = None, handler=None, symbol: str = 'EURUSD', timeframe: str = '1',
            config: BiquoteConfig | None = None) -> Biquote:
    plugin = Biquote(symbol=symbol, timeframe=timeframe, ohlcv_dir=tmp_path,
                     config=config or BiquoteConfig())
    if handler is not None:
        transport = httpx.MockTransport(handler)
        plugin._rest = BiquoteRest('https://example.test/api', transport=transport,
                                   async_transport=transport)
    return plugin


def _bars_handler(request: httpx.Request) -> httpx.Response:
    return httpx.Response(200, json={"symbol": "EURUSD", "bars": BARS})


def __test_timeframes_map_to_biquote_intervals_and_back__():
    expected = {'1': '1m', '5': '5m', '15': '15m', '30': '30m', '60': '1h', '240': '4h', 'D': '1d', '1D': '1d'}
    for timeframe, interval in expected.items():
        assert Biquote.to_exchange_timeframe(timeframe) == interval
    assert Biquote.to_tradingview_timeframe('1h') == '60'
    assert Biquote.to_tradingview_timeframe('1d') == '1D'


def __test_a_timeframe_the_service_lacks_is_a_clear_value_error__():
    with pytest.raises(BiquoteUnsupportedTimeframeError, match='Supported timeframes'):
        Biquote.to_exchange_timeframe('120')
    assert issubclass(BiquoteUnsupportedTimeframeError, ValueError)


def __test_a_tradingview_prefix_is_stripped_from_the_symbol__():
    assert _plugin(symbol='FX:eurusd').symbol == 'EURUSD'
    assert _plugin().normalize_symbol('OANDA:XAUUSD') == 'XAUUSD'


def __test_a_pine_symbol_resolves_through_the_map_and_then_the_prefix_strip__():
    plugin = _plugin(config=BiquoteConfig(symbol_map={'TVC:DEU40': 'DE30'}))
    assert plugin.resolve_symbol('TVC:DEU40') == 'DE30'
    assert plugin.resolve_symbol('FX:GBPUSD') == 'GBPUSD'
    assert plugin.resolve_symbol('USDJPY') == 'USDJPY'


def __test_symbol_info_comes_from_the_curated_table_without_a_request__():
    def no_request(request: httpx.Request) -> httpx.Response:
        raise AssertionError('the curated table needs no request')

    info = _plugin(handler=no_request, timeframe='60').update_symbol_info()
    assert (info.prefix, info.ticker, info.type, info.volumetype) == ('BIQUOTE', 'EURUSD', 'forex', 'tick')
    assert (info.currency, info.basecurrency, info.period) == ('USD', 'EUR', '60')
    assert (info.mintick, info.pricescale, info.minmove) == (0.00001, 100000, 1)
    assert info.timezone == 'America/New_York'
    assert info.opening_hours and info.session_starts and info.session_ends
    assert info.mincontract == 0.0


def __test_an_unlisted_symbol_gets_a_measured_grid_and_a_warning__(caplog):
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == '/api/symbols/ZZZYYY':
            return httpx.Response(200, json={"name": "ZZZYYY", "type": "Forex", "currency": "USD",
                                             "description": "Test pair"})
        return httpx.Response(200, json={"bars": [
            _bar("2026-11-30T21:00:00Z", 1.08335, 5), _bar("2026-11-30T20:00:00Z", 1.0833, 5)]})

    with caplog.at_level(logging.WARNING):
        info = _plugin(handler=handler, symbol='ZZZYYY').update_symbol_info()
    assert (info.pricescale, info.mintick) == (10000, 0.0001)
    assert 'not in the curated Biquote symbol table' in caplog.text
    assert len(info.opening_hours) == 7


def __test_download_writes_the_closed_bars_oldest_first_without_the_forming_one__(tmp_path):
    plugin = _plugin(tmp_path, _bars_handler)
    with plugin:
        plugin.download_ohlcv(datetime(2026, 11, 30, 21, 0, tzinfo=UTC),
                              datetime(2026, 11, 30, 22, 0, tzinfo=UTC))
    with plugin.load_ohlcv_data() as reader:
        bars = list(reader)
    assert [bar.timestamp for bar in bars] == [OPEN_TS - 3 * MINUTE_MS, OPEN_TS - 2 * MINUTE_MS,
                                               OPEN_TS - MINUTE_MS]
    assert [bar.volume for bar in bars] == [40, 34, 33]
    assert bars[-1].close == pytest.approx(1.0882)


def __test_download_says_when_the_service_keeps_less_than_was_asked__(tmp_path, caplog):
    plugin = _plugin(tmp_path, _bars_handler)
    with caplog.at_level(logging.WARNING), plugin:
        plugin.download_ohlcv(datetime(2026, 11, 1, tzinfo=UTC), datetime(2026, 11, 30, 22, 0, tzinfo=UTC))
    assert 'keeps only 3 1m bars of EURUSD' in caplog.text


def __test_download_of_everything_does_not_send_a_start__(tmp_path):
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return _bars_handler(request)

    plugin = _plugin(tmp_path, handler)
    with plugin:
        plugin.download_ohlcv(datetime.fromtimestamp(0), datetime(2026, 11, 30, 22, 0, tzinfo=UTC))
    assert 'from' not in seen[0].url.params


def __test_download_reports_progress_to_the_end__(tmp_path):
    reached: list[datetime] = []
    end = datetime(2026, 11, 30, 22, 0, tzinfo=UTC)
    plugin = _plugin(tmp_path, _bars_handler)
    with plugin:
        plugin.download_ohlcv(datetime(2026, 11, 30, 21, 0, tzinfo=UTC), end, on_progress=reached.append)
    assert reached[-1] == end


def __test_a_forming_bar_of_a_quiet_symbol_is_final_once_its_slot_and_grace_are_over__():
    forming = RestBar(OPEN_TS, 1.0, 1.0, 1.0, 1.0, 3, True)
    assert not is_final_bar(forming, MINUTE_MS, OPEN_TS + MINUTE_MS)
    assert not is_final_bar(forming, MINUTE_MS, OPEN_TS + MINUTE_MS + 4_999)
    assert is_final_bar(forming, MINUTE_MS, OPEN_TS + MINUTE_MS + 5_000)
    assert is_final_bar(forming._replace(is_open=False), MINUTE_MS, OPEN_TS)


@pytest.mark.asyncio
async def __test_backfill_returns_only_final_bars_after_the_given_open__():
    plugin = _plugin(handler=_bars_handler)
    bars = await plugin.backfill_closed_bars('EURUSD', '1', OPEN_TS - 3 * MINUTE_MS)
    assert [bar.timestamp for bar in bars] == [OPEN_TS - 2 * MINUTE_MS, OPEN_TS - MINUTE_MS]
    assert all(bar.is_closed for bar in bars)
    assert bars == await plugin.backfill_closed_bars('EURUSD', '1', OPEN_TS - 3 * MINUTE_MS)
    await plugin._rest.aclose()


@pytest.mark.asyncio
async def __test_backfill_asks_for_the_window_from_the_given_open__():
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return _bars_handler(request)

    plugin = _plugin(handler=handler)
    await plugin.backfill_closed_bars('EURUSD', '1', OPEN_TS - 3 * MINUTE_MS)
    assert seen[0].url.params['from'] == '2026-11-30T21:33:00Z'
    assert seen[0].url.params['interval'] == '1m'
    await plugin._rest.aclose()


def __test_the_symbol_list_is_the_broker_feed_sorted_and_searchable__():
    def handler(request: httpx.Request) -> httpx.Response:
        kind = request.url.params['type']
        return httpx.Response(200, json=[
            {"name": {"Forex": "EURUSD", "Index": "DE30", "Commodity": "XAUUSD", "Stock": "NVDA"}[kind],
             "source": "Broker 1",
             "description": {"Forex": "Euro / US Dollar", "Index": "Germany 30 Index", "Stock": "NVIDIA Corporation",
                             "Commodity": "Gold / US Dollar"}[kind]},
            {"name": f"{kind.upper()}_HRM", "source": "haremaltin", "description": "Aggregator"}])

    plugin = _plugin(handler=handler)
    assert plugin.get_list_of_symbols() == ['DE30', 'EURUSD', 'NVDA', 'XAUUSD']
    assert plugin.get_list_of_symbols(search_term='gold') == ['XAUUSD']

"""The bars of the trading day: what they are built from, when they start and when they are over."""
import asyncio
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

import httpx
import pytest

from pynecore.core.resampler import overnight_opens, trading_day
from pynecore_biquote import provider as provider_module
from pynecore_biquote.config import BiquoteConfig
from pynecore_biquote.grid import HOUR_MS, build_bars, join_history
from pynecore_biquote.provider import Biquote
from pynecore_biquote.rest import BiquoteRest, RestBar
from pynecore_biquote.symbols import load_symbol_table

NEW_YORK = ZoneInfo('America/New_York')
DAY_MS = 24 * HOUR_MS


def _ms(text: str) -> int:
    return int(datetime.fromisoformat(text).replace(tzinfo=UTC).timestamp() * 1000)


def _utc(time_ms: int) -> str:
    return datetime.fromtimestamp(time_ms / 1000, UTC).strftime('%Y-%m-%dT%H:%M')


def _bar(open_time: str, price: float = 1.0, volume: float = 1, is_open: bool = False) -> RestBar:
    return RestBar(_ms(open_time), price, price + 0.5, price - 0.5, price, volume, is_open)


def _hours(first: str, last: str) -> list[RestBar]:
    """Hourly bars whose price counts the hours, both ends included, weekends left out."""
    bars = []
    for number, time_ms in enumerate(range(_ms(first), _ms(last) + 1, HOUR_MS)):
        local = datetime.fromtimestamp(time_ms / 1000, NEW_YORK)
        week_hour = local.weekday() * 24 + local.hour
        if not 4 * 24 + 17 <= week_hour < 6 * 24 + 17:
            bars.append(RestBar(time_ms, number, number + 0.5, number - 0.5, number + 0.25, 1, False))
    return bars


def _grid(symbol: str, timeframe: str):
    return Biquote(symbol=symbol, timeframe=timeframe, config=BiquoteConfig()).bar_grid()


def __test_a_forex_day_runs_from_17_to_17_new_york_and_a_week_has_five__():
    # Friday 2026-12-18 .. Tuesday 2026-12-22, New York is UTC-5
    bars = build_bars(_hours('2026-12-17T22:00', '2026-12-22T21:00'), _grid('EURUSD', '1D'))
    assert [_utc(bar.timestamp) for bar in bars] == ['2026-12-17T22:00', '2026-12-20T22:00', '2026-12-21T22:00']
    assert [bar.tick_volume for bar in bars] == [24, 24, 24]
    assert not any(bar.is_open for bar in bars)


def __test_the_day_follows_the_new_york_clock_in_summer__():
    bars = build_bars(_hours('2026-07-14T21:00', '2026-07-15T20:00'), _grid('EURUSD', '1D'))
    assert [(_utc(bar.timestamp), bar.tick_volume) for bar in bars] == [('2026-07-14T21:00', 24)]


def __test_four_hour_bars_start_at_the_session_open__():
    bars = build_bars(_hours('2026-12-21T22:00', '2026-12-22T21:00'), _grid('EURUSD', '240'))
    assert [_utc(bar.timestamp)[11:] for bar in bars] == ['22:00', '02:00', '06:00', '10:00', '14:00', '18:00']
    index = _grid('US500', '240').slot(_ms('2026-12-22T20:00'))
    # The index session is 23 hours long: its last bar is an hour shorter
    assert (_utc(index.open), _utc(index.end)) == ('2026-12-22T19:00', '2026-12-22T22:00')


def __test_an_hour_outside_the_measured_hours_belongs_to_the_nearest_trading_day__():
    # The Australian index closes at 17:00 New York on Friday and opens at 19:00 on Sunday while only
    # New York is on summer time; the table says 16:00 and 18:00
    hours = [_bar(time, number + 1) for number, time in enumerate((
        '2026-07-17T19:00', '2026-07-17T20:00', '2026-07-19T21:00', '2026-07-19T22:00', '2026-07-19T23:00'))]
    days = build_bars(hours, _grid('AUS200', '1D'))
    assert [(_utc(bar.timestamp), bar.open, bar.close) for bar in days] == [
        ('2026-07-16T22:00', 1, 2), ('2026-07-19T22:00', 3, 5)]
    assert _utc(_grid('AUS200', '1D').slot(hours[2].timestamp).start) == '2026-07-18T21:00'
    bars = build_bars(hours, _grid('AUS200', '240'))
    assert [(_utc(bar.timestamp), bar.open, bar.close) for bar in bars] == [
        ('2026-07-17T18:00', 1, 2), ('2026-07-19T22:00', 3, 5)]


def __test_a_day_is_open_until_its_last_hour_is_closed__():
    grid = _grid('EURUSD', '1D')
    assert build_bars(_hours('2026-12-21T22:00', '2026-12-22T20:00'), grid)[-1].is_open
    whole = _hours('2026-12-21T22:00', '2026-12-22T21:00')
    assert not build_bars(whole, grid)[-1].is_open
    assert build_bars(whole[:-1] + [whole[-1]._replace(is_open=True)], grid)[-1].is_open


def __test_older_days_come_from_the_utc_bars_with_sunday_in_monday__():
    grid = _grid('EURUSD', '1D')
    daily = [_bar('2026-12-10T00:00', 10, 100), _bar('2026-12-11T00:00', 11, 100), _bar('2026-12-13T00:00', 12, 5),
             _bar('2026-12-14T00:00', 13, 100), _bar('2026-12-15T00:00', 14, 100), _bar('2026-12-16T00:00', 15, 100)]
    # The hourly history starts in the middle of Tuesday, the 15th
    bars = join_history(_hours('2026-12-15T08:00', '2026-12-16T21:00'), daily, grid)
    assert [_utc(bar.timestamp) for bar in bars] == [
        '2026-12-09T22:00', '2026-12-10T22:00', '2026-12-13T22:00', '2026-12-14T22:00', '2026-12-15T22:00']
    monday = bars[2]
    assert (monday.open, monday.high, monday.low, monday.close, monday.tick_volume) == (12, 13.5, 11.5, 13, 105)
    assert bars[3].close == 14 and bars[4].tick_volume == 24


def __test_older_four_hour_bars_do_not_overlap_the_built_ones__():
    grid = _grid('EURUSD', '240')
    service = [_bar(f'2026-12-15T{hour:02d}:00') for hour in range(0, 24, 4)]
    bars = join_history(_hours('2026-12-15T10:00', '2026-12-15T21:00'), service, grid)
    assert [_utc(bar.timestamp)[11:] for bar in bars] == ['00:00', '04:00', '10:00', '14:00', '18:00']


def __test_a_share_keeps_the_service_days_stamped_with_the_exchange_open__():
    for symbol in ('NVDA', 'ABT'):
        grid = _grid(symbol, '1D')
        bars = build_bars([_bar('2026-07-01T00:00'), _bar('2026-12-23T00:00')], grid)
        assert [_utc(bar.timestamp) for bar in bars] == ['2026-07-01T13:30', '2026-12-23T14:30']
        assert grid.slot(bars[-1].timestamp).end == _ms('2026-12-24T00:00')


def __test_the_runtime_puts_every_daily_bar_on_its_own_trading_day__():
    """Every symbol of the table that trades all week, over a year of daily bars."""
    wrong: list[str] = []
    for name in load_symbol_table().symbols:
        plugin = Biquote(symbol=name, timeframe='1D', config=BiquoteConfig())
        info, grid = plugin.update_symbol_info(), plugin.bar_grid()
        overnight = overnight_opens(info.opening_hours, info.session_starts)
        if {start.day for start in info.session_starts} >= {0, 1, 2, 3}:
            for week in range(0, 52, 5):
                for weekday in range(5):
                    day = date(2026, 1, 5) + timedelta(weeks=week, days=weekday)
                    service = RestBar(_ms(f'{day}T00:00'), 1, 1, 1, 1, 1, False)
                    opened = (join_history([], [service], grid) if hasattr(grid, 'slot_of_service_bar')
                              else build_bars([service], grid))[0].timestamp
                    if trading_day(opened // 1000, ZoneInfo(info.timezone), overnight) != day:
                        wrong.append(f'{name} {day}')
    assert not wrong


def _rest(handler) -> BiquoteRest:
    transport = httpx.MockTransport(handler)
    return BiquoteRest('https://example.test/api', transport=transport, async_transport=transport)


def _wire(bars: list[RestBar], request: httpx.Request) -> httpx.Response:
    params = request.url.params
    lower = _ms(params['from'].rstrip('Z')) if 'from' in params else 0
    upper = _ms(params['to'].rstrip('Z')) if 'to' in params else 1 << 62
    chosen = [bar for bar in bars if lower <= bar.timestamp <= upper][-int(params['limit']):]
    return httpx.Response(200, json={'bars': [
        {'openTime': _utc(bar.timestamp) + ':00Z', 'open': bar.open, 'high': bar.high, 'low': bar.low,
         'close': bar.close, 'tickVolume': bar.tick_volume, 'isOpen': bar.is_open} for bar in reversed(chosen)]})


def __test_download_writes_trading_days_and_resumes_after_them__(tmp_path, monkeypatch):
    now = _ms('2026-12-22T12:30')
    monkeypatch.setattr(provider_module, 'epoch_time', lambda: now / 1000)
    hours = _hours('2026-12-15T08:00', '2026-12-22T12:00')
    hours[-1] = hours[-1]._replace(is_open=True)
    days = [_bar(f'2026-12-{day}T00:00', day) for day in (13, 14, 15, 16, 17, 18, 20, 21)]
    plugin = Biquote(symbol='EURUSD', timeframe='1D', ohlcv_dir=tmp_path, config=BiquoteConfig())
    plugin._rest = _rest(lambda request: _wire(
        days if request.url.params['interval'] == '1d' else hours, request))
    end = datetime.fromtimestamp(now / 1000, UTC)
    with plugin:
        plugin.download_ohlcv(datetime(2026, 12, 13, tzinfo=UTC), end)
    with plugin.load_ohlcv_data() as reader:
        first = [_utc(bar.timestamp) for bar in reader]
    # Tuesday, the 22nd, is still forming
    assert first == ['2026-12-13T22:00', '2026-12-14T22:00', '2026-12-15T22:00', '2026-12-16T22:00',
                     '2026-12-17T22:00', '2026-12-20T22:00']


@pytest.mark.asyncio
async def __test_the_stream_goes_on_from_the_hours_of_the_day_and_closes_it_at_17__(monkeypatch):
    clock = [_ms('2026-12-22T20:30') / 1000]
    monkeypatch.setattr(provider_module, 'epoch_time', lambda: clock[0])

    class Hub:
        is_open = True
        last_received = float('inf')

        def __init__(self, *_args, on_invocation, **_kwargs) -> None:
            Hub.send = on_invocation

        async def start(self) -> None: ...

        async def invoke(self, *_args) -> None: ...

        async def stop(self) -> None:
            self.is_open = False

    monkeypatch.setattr(provider_module, 'SignalRClient', Hub)
    hours = _hours('2026-12-20T22:00', '2026-12-22T21:00')

    def answer(request: httpx.Request) -> httpx.Response:
        assert request.url.params['interval'] == '1h'
        known = [bar._replace(is_open=bar.timestamp + HOUR_MS > clock[0] * 1000)
                 for bar in hours if bar.timestamp <= clock[0] * 1000]
        return _wire(known, request)

    def quote(open_time: str, price: float) -> None:
        Hub.send('ReceiveTick', [{'symbol': 'EURUSD', 'mid': price, 'timestamp': open_time + ':00Z'}])

    plugin = Biquote(symbol='EURUSD', timeframe='1D', config=BiquoteConfig())
    plugin._rest = _rest(answer)
    await plugin.connect()
    quote('2026-12-22T20:31', 99.0)
    forming = await asyncio.wait_for(plugin.watch_ohlcv('EURUSD', '1D'), 1)
    assert (_utc(forming.timestamp), forming.open, forming.close, forming.is_closed) == (
        '2026-12-21T22:00', 24, 99.0, False)
    clock[0] = _ms('2026-12-22T22:00') / 1000 + 10
    quote('2026-12-22T22:00', 50.0)
    closed = await asyncio.wait_for(plugin.watch_ohlcv('EURUSD', '1D'), 1)
    following = await asyncio.wait_for(plugin.watch_ohlcv('EURUSD', '1D'), 1)
    assert (_utc(closed.timestamp), closed.close, closed.is_closed) == ('2026-12-21T22:00', 47.25, True)
    assert (_utc(following.timestamp), following.open, following.is_closed) == ('2026-12-22T22:00', 50.0, False)
    assert await plugin.backfill_closed_bars('EURUSD', '1D', _ms('2026-12-20T22:00')) == [closed]
    await plugin.disconnect()

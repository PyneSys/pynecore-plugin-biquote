"""REST client: bar parsing, request parameters and error mapping."""
import httpx
import pytest

from pynecore_biquote.exceptions import (
    BiquoteError,
    BiquoteRateLimitError,
    BiquoteSymbolError,
    BiquoteTransientError,
)
from pynecore_biquote.rest import BiquoteRest, parse_bars

OPEN_BAR = {"openTime": "2026-11-30T21:36:00Z", "open": 1.08833, "high": 1.08837,
            "low": 1.08831, "close": 1.08831, "volume": 0, "tickVolume": 39, "isOpen": True}
CLOSED_BAR = {"openTime": "2026-11-30T21:35:00Z", "open": 1.08834, "high": 1.0884,
              "low": 1.08833, "close": 1.08833, "volume": 0, "tickVolume": 33, "isOpen": False}


def _rest(handler) -> BiquoteRest:
    transport = httpx.MockTransport(handler)
    return BiquoteRest('https://example.test/api', transport=transport, async_transport=transport)


def __test_bars_are_sorted_oldest_first_with_the_forming_bar_last__():
    bars = parse_bars({"symbol": "EURUSD", "interval": "1m", "bars": [OPEN_BAR, CLOSED_BAR]})
    assert [bar.timestamp for bar in bars] == [1796074500000, 1796074560000]
    assert [bar.is_open for bar in bars] == [False, True]
    assert bars[0].tick_volume == 33.0


def __test_a_malformed_bar_is_an_error__():
    with pytest.raises(BiquoteError):
        parse_bars({"bars": [{"openTime": "2026-11-30T21:35:00Z"}]})
    with pytest.raises(BiquoteError):
        parse_bars({"message": "nope"})


def __test_ohlc_sends_the_interval_the_window_and_the_limit__():
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"bars": [CLOSED_BAR]})

    bars = _rest(handler).ohlc('EURUSD', '1m', from_ms=1796074500000, to_ms=1796074800000, limit=50)
    assert len(bars) == 1
    assert seen[0].url.path == '/api/EURUSD/ohlc'
    assert dict(seen[0].url.params) == {
        'interval': '1m', 'limit': '50', 'from': '2026-11-30T21:35:00Z', 'to': '2026-11-30T21:40:00Z'}


@pytest.mark.asyncio
async def __test_the_async_form_parses_like_the_blocking_one__():
    rest = _rest(lambda request: httpx.Response(200, json={"bars": [OPEN_BAR, CLOSED_BAR]}))
    assert await rest.aohlc('EURUSD', '1m') == rest.ohlc('EURUSD', '1m')
    await rest.aclose()


def __test_rate_limit_carries_the_retry_after__():
    rest = _rest(lambda request: httpx.Response(429, headers={'Retry-After': '12'}))
    with pytest.raises(BiquoteRateLimitError) as error:
        rest.ohlc('EURUSD', '1m')
    assert error.value.retry_after == 12.0
    assert error.value.retryable


def __test_a_server_error_is_transient_and_an_unknown_symbol_is_not__():
    with pytest.raises(BiquoteTransientError):
        _rest(lambda request: httpx.Response(503)).ohlc('EURUSD', '1m')
    with pytest.raises(BiquoteSymbolError):
        _rest(lambda request: httpx.Response(404)).symbol('GER40')


def __test_a_rejected_request_is_a_permanent_error__():
    rest = _rest(lambda request: httpx.Response(400, json={"message": "Invalid interval '2h'"}))
    with pytest.raises(BiquoteError) as error:
        rest.ohlc('EURUSD', '2h')
    assert not error.value.retryable


def __test_a_dropped_connection_and_a_non_json_body_are_transient__():
    def refuse(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError('refused')

    with pytest.raises(BiquoteTransientError):
        _rest(refuse).ohlc('EURUSD', '1m')
    with pytest.raises(BiquoteTransientError):
        _rest(lambda request: httpx.Response(200, text='<html>gateway</html>')).ohlc('EURUSD', '1m')


def __test_symbols_filter_by_type_and_recency__():
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json=[{"name": "DE30"}])

    assert _rest(handler).symbols('Index', 7) == [{"name": "DE30"}]
    assert dict(seen[0].url.params) == {'type': 'Index', 'quotedWithinDays': '7'}

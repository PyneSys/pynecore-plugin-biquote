"""REST client of the Biquote market-data API.

Three endpoints are used: the symbol list, one symbol's metadata and the OHLC
bars. The service is public, keyless and rate limited per IP, so the client
carries no credentials and no pacing: a ``429`` or a failed transport surfaces as
a transient error and the caller (the download loop, the live runner) decides
when to ask again.

Every call exists in a blocking form for the download path and an ``a``-prefixed
coroutine for the live path; both share the request building and the response
checks, so a bar parses the same on either.
"""
from datetime import UTC, datetime
from typing import NamedTuple

import httpx

from .exceptions import (
    BiquoteError,
    BiquoteRateLimitError,
    BiquoteSymbolError,
    BiquoteTransientError,
)
from .helpers import REQUEST_TIMEOUT_S, REST_BAR_LIMIT, REST_URL, parse_retry_after, parse_wire_time


class RestBar(NamedTuple):
    """One bar of the ``ohlc`` endpoint, built from the mid price.

    :ivar timestamp: Bar open, Unix milliseconds (UTC).
    :ivar tick_volume: Number of ticks of the bar; the only volume the feed has
        (``volume`` is always 0 on forex and CFDs).
    :ivar is_open: ``True`` for the bar still forming.
    """
    timestamp: int
    open: float
    high: float
    low: float
    close: float
    tick_volume: float
    is_open: bool


def parse_bar(raw: dict) -> RestBar:
    """Build a :class:`RestBar` from one entry of the ``bars`` array.

    :param raw: The decoded JSON object of the bar.
    :return: The parsed bar.
    :raises BiquoteError: If a field is missing or malformed.
    """
    try:
        return RestBar(
            timestamp=parse_wire_time(raw['openTime']),
            open=float(raw['open']),
            high=float(raw['high']),
            low=float(raw['low']),
            close=float(raw['close']),
            tick_volume=float(raw['tickVolume']),
            is_open=bool(raw['isOpen']),
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise BiquoteError(f"Malformed Biquote bar {raw!r}: {exc}") from exc


def parse_bars(payload: dict) -> list[RestBar]:
    """Parse an ``ohlc`` response into bars in ascending time order.

    The service answers newest first; the order is normalised here so no caller
    depends on it.

    :param payload: The decoded JSON body of ``GET /{symbol}/ohlc``.
    :return: The bars, oldest first, the forming bar (if any) last.
    :raises BiquoteError: If the body has no ``bars`` array or a bar is malformed.
    """
    try:
        raw_bars = payload['bars']
    except (KeyError, TypeError) as exc:
        raise BiquoteError(f"Unexpected Biquote ohlc response: {payload!r}") from exc
    return sorted((parse_bar(raw) for raw in raw_bars), key=lambda bar: bar.timestamp)


def _wire_time(time_ms: int) -> str:
    """Format Unix milliseconds the way the ``from`` / ``to`` parameters expect."""
    return datetime.fromtimestamp(time_ms / 1000, UTC).strftime('%Y-%m-%dT%H:%M:%SZ')


def _ohlc_params(interval: str, from_ms: int | None, to_ms: int | None, limit: int) -> dict:
    """Build the query string of an ``ohlc`` request."""
    params: dict[str, str | int] = {'interval': interval, 'limit': limit}
    if from_ms is not None:
        params['from'] = _wire_time(from_ms)
    if to_ms is not None:
        params['to'] = _wire_time(to_ms)
    return params


def _decode(response: httpx.Response, what: str) -> dict | list:
    """Check a response and return its decoded JSON body.

    :param response: The HTTP response.
    :param what: Short description of the request, for the error messages.
    :raises BiquoteRateLimitError: On ``429``.
    :raises BiquoteTransientError: On a 5xx or a body that is not JSON.
    :raises BiquoteSymbolError: On ``404``.
    :raises BiquoteError: On any other non-success status.
    """
    status = response.status_code
    if status == 429:
        raise BiquoteRateLimitError(f"Biquote rate limit hit on {what}",
                                    retry_after=parse_retry_after(response.headers.get('Retry-After')))
    if status >= 500:
        raise BiquoteTransientError(f"Biquote answered {status} on {what}")
    if status == 404:
        raise BiquoteSymbolError(f"Biquote does not know {what}")
    if status >= 400:
        detail = response.text[:200]
        raise BiquoteError(f"Biquote rejected {what} with {status}: {detail}")
    try:
        return response.json()
    except ValueError as exc:
        raise BiquoteTransientError(f"Biquote answered {what} with a body that is not JSON") from exc


class BiquoteRest:
    """Blocking and asynchronous client of the Biquote REST API.

    The blocking client is created on first use; the asynchronous one is created
    on first use inside the event loop that runs the live stream and is closed by
    :meth:`aclose`, because an async client must not outlive its loop.
    """

    def __init__(self, base_url: str = REST_URL, *,
                 transport: httpx.BaseTransport | None = None,
                 async_transport: httpx.AsyncBaseTransport | None = None,
                 timeout: float = REQUEST_TIMEOUT_S) -> None:
        """
        :param base_url: The API base URL.
        :param transport: Replaces the network transport of the blocking client; the
            tests hand in an :class:`httpx.MockTransport`.
        :param async_transport: The same for the asynchronous client.
        :param timeout: Seconds one request may take.
        """
        self._base_url = base_url.rstrip('/')
        self._transport = transport
        self._async_transport = async_transport
        self._timeout = timeout
        self._client: httpx.Client | None = None
        self._aclient: httpx.AsyncClient | None = None

    def close(self) -> None:
        """Close the blocking client."""
        if self._client is not None:
            self._client.close()
            self._client = None

    async def aclose(self) -> None:
        """Close the asynchronous client."""
        if self._aclient is not None:
            await self._aclient.aclose()
            self._aclient = None

    def _sync_client(self) -> httpx.Client:
        if self._client is None:
            self._client = httpx.Client(base_url=self._base_url, timeout=self._timeout,
                                        transport=self._transport)
        return self._client

    def _async_client(self) -> httpx.AsyncClient:
        if self._aclient is None:
            self._aclient = httpx.AsyncClient(base_url=self._base_url, timeout=self._timeout,
                                              transport=self._async_transport)
        return self._aclient

    def _get(self, path: str, params: dict | None, what: str) -> dict | list:
        try:
            response = self._sync_client().get(path, params=params)
        except httpx.TransportError as exc:
            raise BiquoteTransientError(
                f"Biquote transport error on {what}: {str(exc) or type(exc).__name__}") from exc
        return _decode(response, what)

    async def _aget(self, path: str, params: dict | None, what: str) -> dict | list:
        try:
            response = await self._async_client().get(path, params=params)
        except httpx.TransportError as exc:
            raise BiquoteTransientError(
                f"Biquote transport error on {what}: {str(exc) or type(exc).__name__}") from exc
        return _decode(response, what)

    # --- symbols ------------------------------------------------------------

    def symbols(self, symbol_type: str | None = None, quoted_within_days: int | None = None) -> list[dict]:
        """List the symbols of the service.

        :param symbol_type: Only this Biquote type (``Forex``, ``Index`` ...).
        :param quoted_within_days: Only symbols quoted within this many days.
        :return: The decoded symbol objects.
        """
        params: dict[str, str | int] = {}
        if symbol_type is not None:
            params['type'] = symbol_type
        if quoted_within_days is not None:
            params['quotedWithinDays'] = quoted_within_days
        result = self._get('/symbols', params, 'the symbol list')
        assert isinstance(result, list)
        return result

    def symbol(self, name: str) -> dict:
        """Fetch one symbol's metadata (``digits``, ``tickSize``, ``currency`` ...).

        :param name: The Biquote symbol name.
        :raises BiquoteSymbolError: If the service does not know the symbol.
        """
        result = self._get(f'/symbols/{name}', None, f'symbol {name}')
        assert isinstance(result, dict)
        return result

    # --- bars ---------------------------------------------------------------

    def ohlc(self, symbol: str, interval: str, *, from_ms: int | None = None,
             to_ms: int | None = None, limit: int = REST_BAR_LIMIT) -> list[RestBar]:
        """Fetch bars of a symbol, oldest first.

        The answer reaches back only as far as the interval's stored depth, and the
        forming bar is included as the last entry (``is_open``).

        :param symbol: The Biquote symbol name.
        :param interval: A Biquote interval (``1m`` ... ``1d``).
        :param from_ms: Earliest bar open wanted, Unix milliseconds.
        :param to_ms: Latest bar open wanted, Unix milliseconds.
        :param limit: Most bars to return.
        """
        params = _ohlc_params(interval, from_ms, to_ms, limit)
        result = self._get(f'/{symbol}/ohlc', params, f'{symbol} {interval} bars')
        assert isinstance(result, dict)
        return parse_bars(result)

    async def aohlc(self, symbol: str, interval: str, *, from_ms: int | None = None,
                    to_ms: int | None = None, limit: int = REST_BAR_LIMIT) -> list[RestBar]:
        """Asynchronous form of :meth:`ohlc`."""
        params = _ohlc_params(interval, from_ms, to_ms, limit)
        result = await self._aget(f'/{symbol}/ohlc', params, f'{symbol} {interval} bars')
        assert isinstance(result, dict)
        return parse_bars(result)

"""Module-level constants and stateless helpers of the Biquote plugin.

Endpoint constants, the timeframe tables, the symbol-type table and the wire
parsers. Everything here is pure: it touches no class state and no network.
"""
from datetime import datetime
from typing import Literal

REST_URL = 'https://biquote.io/api'
HUB_URL = 'https://biquote.io/hubs/tick'

# TradingView timeframe -> Biquote ``interval``. These are the only intervals the
# service accepts (``1w``, ``2h`` ... answer ``Invalid interval``).
TIMEFRAMES: dict[str, str] = {
    '1': '1m',
    '5': '5m',
    '15': '15m',
    '30': '30m',
    '60': '1h',
    '240': '4h',
    '1D': '1d',
}

TIMEFRAMES_INV = {v: k for k, v in TIMEFRAMES.items()}

# Biquote symbol ``type`` -> SymInfo type
TYPES: dict[str, Literal['forex', 'index', 'commodity', 'crypto', 'stock']] = {
    'Forex': 'forex',
    'Index': 'index',
    'Commodity': 'commodity',
    'Crypto': 'crypto',
    'Stock': 'stock',
}

# The symbol types the provider lists: the markets the free feed is meant for.
LISTED_TYPES = ('Forex', 'Index', 'Commodity', 'Stock')

# The sources that quote the broker CFD feed this plugin is for. The catalogue also
# lists aggregator sources (Turkish gold dealers, exchange futures, crypto) that are
# other markets with their own hours and are not served.
TARGET_SOURCES = ('Broker 1', 'ScoreCM.com')

# Largest page one ``ohlc`` call returns. The stored depth per interval is much
# shorter than this, so one call covers the whole history of every interval.
REST_BAR_LIMIT = 1000

# Seconds one REST request may take before it counts as a transport failure.
REQUEST_TIMEOUT_S = 15.0

# A symbol counts as listed when it was quoted within this many days.
QUOTED_WITHIN_DAYS = 7

# SignalR: the keep-alive ping the client sends, and the silence after which the
# transport counts as dead. The server pings every 15 s on its own, so 45 s of
# silence is three missed pings, not a quiet market.
HUB_PING_INTERVAL_S = 15.0
HUB_SILENCE_LIMIT_S = 45.0

# Seconds between two checks of the hub's silence.
HUB_WATCHDOG_TICK_S = 1.0

# Seconds the connection setup (negotiate, handshake, subscribe) may take.
HUB_SETUP_TIMEOUT_S = 15.0


def parse_retry_after(header: str | None) -> float | None:
    """Seconds a ``Retry-After`` header asks the client to wait.

    :param header: The header value, ``None`` when the response had none.
    :return: The delay, or ``None`` for a missing header or an HTTP-date form.
    """
    if header and header.replace('.', '', 1).isdigit():
        return float(header)
    return None


def parse_wire_time(value: str) -> int:
    """Parse a Biquote ISO-8601 UTC timestamp (``2026-11-30T21:36:00Z``).

    :param value: Timestamp string as the service writes it.
    :return: Unix time in milliseconds.
    """
    return int(datetime.fromisoformat(value).timestamp() * 1000)

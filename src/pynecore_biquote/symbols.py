"""The curated symbol table and the session conversion.

Biquote's own symbol metadata cannot be trusted for a Pine runtime: ``DE30``
reports two digits while it quotes one, and its currency is ``USD`` while the DAX
is quoted in euros. It also publishes no trading hours at all, only the momentary
``marketState``. So each listed symbol has a measured entry in
``biquote_symbols.json`` (written by ``scripts/measure_symbols.py`` from the
service's own bars): price grid, currency and a trading-hours *profile*.

A profile is the symbol's regular week as a list of spans in one timezone, at least
one per trading day: ``["sun", "17:00", "mon", "17:00"]`` is Monday's session of a forex
pair. :func:`week_spans_to_session` turns spans into the interval and marker lists a
:class:`~pynecore.core.syminfo.SymInfo` carries. The daily chart of a US share follows the
exchange's own hours, whatever longer hours it is quoted in: such a profile names the one
of its daily bars (``daily``).

The same file is read by the web twin of this plugin, so the two sides cannot
drift apart.
"""
import json
from dataclasses import dataclass
from datetime import time
from decimal import Decimal
from functools import cache
from importlib import resources
from typing import Literal

from pynecore.core.syminfo import SymInfoInterval, SymInfoSession

TABLE_RESOURCE = 'biquote_symbols.json'

# The widest price grid the plugin measures; the service quotes at most 6 decimals.
MAX_DECIMALS = 8

_DAYS = {'mon': 0, 'tue': 1, 'wed': 2, 'thu': 3, 'fri': 4, 'sat': 5, 'sun': 6}
_END_OF_DAY = time(23, 59, 59)
_START_OF_DAY = time(0, 0, 0)
_WEEK_SECONDS = 7 * 86_400

SymbolType = Literal['forex', 'index', 'commodity', 'crypto', 'stock']


@dataclass(frozen=True)
class SessionSpan:
    """A session of the weekly template, at most a day long, in the profile's timezone."""
    start_day: int
    start: time
    end_day: int
    end: time


@dataclass(frozen=True)
class SessionProfile:
    """The regular trading week of a group of symbols."""
    timezone: str
    spans: tuple[SessionSpan, ...]
    daily: str | None = None
    """The profile of the symbol's daily bars, when it is another one."""


@dataclass(frozen=True)
class SymbolEntry:
    """One measured symbol."""
    name: str
    type: SymbolType
    description: str
    currency: str
    basecurrency: str | None
    mintick: float
    pricescale: int
    pointvalue: float
    profile: str


@dataclass(frozen=True)
class SymbolTable:
    """The curated symbols and the session profiles they refer to."""
    symbols: dict[str, SymbolEntry]
    profiles: dict[str, SessionProfile]

    def profile_of(self, entry: SymbolEntry, *, daily: bool) -> SessionProfile:
        """The trading hours of a symbol's bars.

        :param entry: The symbol.
        :param daily: Whether the bars are daily ones.
        """
        profile = self.profiles[entry.profile]
        return self.profiles[profile.daily] if daily and profile.daily else profile


def _parse_time(text: str) -> time:
    return time.fromisoformat(text)


def _parse_span(raw: list[str]) -> SessionSpan:
    start_day, start, end_day, end = raw
    return SessionSpan(_DAYS[start_day], _parse_time(start), _DAYS[end_day], _parse_time(end))


def parse_table(data: dict) -> SymbolTable:
    """Build the table from the decoded ``biquote_symbols.json``.

    :param data: The decoded JSON document.
    :raises ValueError: If a symbol names a profile that is not defined.
    """
    profiles = {
        name: SessionProfile(raw['timezone'], tuple(_parse_span(span) for span in raw['spans']),
                             raw.get('daily'))
        for name, raw in data['profiles'].items()
    }
    symbols: dict[str, SymbolEntry] = {}
    for name, raw in data['symbols'].items():
        if raw['profile'] not in profiles:
            raise ValueError(f"{name}: unknown session profile {raw['profile']!r}")
        symbols[name] = SymbolEntry(
            name=name, type=raw['type'], description=raw['description'],
            currency=raw['currency'], basecurrency=raw.get('basecurrency'),
            mintick=float(raw['mintick']), pricescale=int(raw['pricescale']),
            pointvalue=float(raw.get('pointvalue', 1.0)), profile=raw['profile'])
    return SymbolTable(symbols, profiles)


@cache
def load_symbol_table() -> SymbolTable:
    """Load the packaged symbol table (once per process)."""
    text = resources.files('pynecore_biquote').joinpath(TABLE_RESOURCE).read_text('utf-8')
    return parse_table(json.loads(text))


def _week_second(day: int, clock: time) -> int:
    return day * 86_400 + clock.hour * 3600 + clock.minute * 60 + clock.second


def week_spans_to_session(spans: tuple[SessionSpan, ...]) -> tuple[
        list[SymInfoInterval], list[SymInfoSession], list[SymInfoSession]]:
    """Convert a weekly span template into SymInfo's session lists.

    A span becomes one interval under the weekday it starts on, as TradingView states
    it: ``17:00-17:00`` is a forex day that opens the evening before. The runtime tells
    from an interval that crosses midnight that its evening belongs to the next trading
    day, so a session is never split at midnight.

    :param spans: The weekly spans, in the symbol's timezone.
    :return: ``(opening_hours, session_starts, session_ends)``.
    :raises ValueError: If a span is longer than a day, which an interval cannot express.
    """
    opening_hours: list[SymInfoInterval] = []
    starts: list[SymInfoSession] = []
    ends: list[SymInfoSession] = []
    for span in spans:
        length = (_week_second(span.end_day, span.end) - _week_second(span.start_day, span.start)) % _WEEK_SECONDS
        if not 0 < length <= 86_400:
            raise ValueError(f"a session span must not be longer than a day: {span}")
        starts.append(SymInfoSession(day=span.start_day, time=span.start))
        ends.append(SymInfoSession(day=span.end_day, time=span.end))
        opening_hours.append(SymInfoInterval(day=span.start_day, start=span.start, end=span.end))
    return opening_hours, starts, ends


#: Open around the clock: the hours of a symbol nobody measured
ALL_WEEK = SessionProfile('UTC', tuple(
    SessionSpan(day, _START_OF_DAY, day, _END_OF_DAY) for day in range(7)))


def measure_decimals(prices: list[float]) -> int:
    """The price grid of a quote series: the most decimals any price carries.

    The wire format drops trailing zeros, so a long series of one symbol shows its
    real grid in the finest price it contains.

    :param prices: Quoted prices of one symbol.
    :return: Decimal places, 0 for an empty series.
    """
    places = 0
    for price in prices:
        exponent = Decimal(repr(price)).as_tuple().exponent
        if isinstance(exponent, int):
            places = max(places, -exponent)
    return min(places, MAX_DECIMALS)


def quote_decimals_from_mids(prices: list[float]) -> int:
    """The quote grid of a symbol, from prices that are mids of bid and ask.

    A mid sits on half a tick whenever the spread is an odd number of ticks
    (``(1.08830 + 1.08835) / 2 = 1.088325``), so a long series of mids carries one
    decimal more than the quotes it was built from. Measured against the streamed
    quotes of 60 symbols, "one less" matched every time.

    :param prices: Mid prices of one symbol, as many as available.
    :return: Decimal places of the bid and ask quotes.
    """
    return max(measure_decimals(prices) - 1, 0)

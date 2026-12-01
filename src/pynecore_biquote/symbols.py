"""The curated symbol table and the session conversion.

Biquote's own symbol metadata cannot be trusted for a Pine runtime: ``DE30``
reports two digits while it quotes one, and its currency is ``USD`` while the DAX
is quoted in euros. It also publishes no trading hours at all, only the momentary
``marketState``. So each listed symbol has a measured entry in
``biquote_symbols.json`` (written by ``scripts/measure_symbols.py`` from the
service's own bars): price grid, currency and a trading-hours *profile*.

A profile is the symbol's regular week as a list of continuous spans in one
timezone: ``["sun", "17:00", "fri", "17:00"]`` is a market open from Sunday 17:00
to Friday 17:00. :func:`week_spans_to_session` turns spans into the interval and
marker lists a :class:`~pynecore.core.syminfo.SymInfo` carries.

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

SymbolType = Literal['forex', 'index', 'commodity', 'crypto', 'stock']


@dataclass(frozen=True)
class SessionSpan:
    """A continuous open stretch of the weekly template, in the profile's timezone."""
    start_day: int
    start: time
    end_day: int
    end: time


@dataclass(frozen=True)
class SessionProfile:
    """The regular trading week of a group of symbols."""
    timezone: str
    spans: tuple[SessionSpan, ...]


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
        name: SessionProfile(raw['timezone'], tuple(_parse_span(span) for span in raw['spans']))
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


def week_spans_to_session(spans: tuple[SessionSpan, ...]) -> tuple[
        list[SymInfoInterval], list[SymInfoSession], list[SymInfoSession]]:
    """Convert a weekly span template into SymInfo's session lists.

    A span that runs across midnight becomes one interval per local day, since
    PyneCore's session check matches an interval to the weekday it starts on.
    Only the real boundaries of a span get a start / end marker, never the
    midnight splits.

    :param spans: The weekly spans, in the symbol's timezone.
    :return: ``(opening_hours, session_starts, session_ends)``.
    :raises ValueError: If a span ends exactly at midnight, which the split cannot
        express; state such an end as ``23:59:59`` of the previous day.
    """
    opening_hours: list[SymInfoInterval] = []
    starts: list[SymInfoSession] = []
    ends: list[SymInfoSession] = []
    for span in spans:
        if span.end == _START_OF_DAY:
            raise ValueError("a session span must not end at midnight")
        starts.append(SymInfoSession(day=span.start_day, time=span.start))
        ends.append(SymInfoSession(day=span.end_day, time=span.end))
        day, begin = span.start_day, span.start
        while not (day == span.end_day and begin < span.end):
            opening_hours.append(SymInfoInterval(day=day, start=begin, end=_END_OF_DAY))
            day, begin = (day + 1) % 7, _START_OF_DAY
        opening_hours.append(SymInfoInterval(day=day, start=begin, end=span.end))
    return opening_hours, starts, ends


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

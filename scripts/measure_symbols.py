"""Measure the listed Biquote symbols and write ``biquote_symbols.json``.

Biquote's symbol metadata is not reliable and it publishes no trading hours, so the
curated table is measured from the service's own bars:

* the price grid is the finest decimal grid of the bid and ask quotes. A bar is built
  from the mid, which sits on half a tick (``(1.08830 + 1.08835) / 2``), so the bars
  carry one decimal more than the quotes. The quotes are sampled from the live stream;
  a symbol that barely ticks falls back to the bars' decimals minus one;
* the currency of a forex pair is its quote leg, of an index a curated value
  (the service calls every index USD);
* the trading hours come from the hours that carry a 1h bar, read in New York time
  (the service cuts its week at 17:00 New York, which the data confirms): Monday to
  Thursday are pooled by majority, so a one-off feed outage does not become a
  session break, and Friday, Saturday and Sunday are merged as a union, so a
  holiday's early close does not shorten the regular week. A market open for more than
  a day at a stretch is cut where the trading day turns, at 17:00 New York;
* a US share is quoted in cents and its hours are one of three kinds
  (:data:`SHARE_HOURS`), measured from the 30-minute bars of a longer history than the
  service keeps. Its daily chart has the exchange's own hours, as on TradingView.

Run from the plugin directory::

    PYTHONPATH=src python scripts/measure_symbols.py [--allow-removals]

A run that no longer finds a symbol of the current table leaves the table as it is
and lists the missing symbols; ``--allow-removals`` drops them.

The 1h window is only about eleven days, so the hours are measured at hour
resolution and in winter time. Whether the hours follow New York's daylight-saving
shift in summer cannot be measured from this window; re-run in the summer.
"""
import asyncio
import json
import sys
from collections import Counter, defaultdict
from datetime import UTC, date, datetime
from pathlib import Path
from time import time
from zoneinfo import ZoneInfo

from pynecore_biquote.helpers import HUB_URL, LISTED_TYPES, QUOTED_WITHIN_DAYS, TARGET_SOURCES, TYPES
from pynecore_biquote.rest import BiquoteRest, RestBar
from pynecore_biquote.signalr import SignalRClient
from pynecore_biquote.symbols import measure_decimals, quote_decimals_from_mids

OUTPUT = Path(__file__).resolve().parent.parent / 'src' / 'pynecore_biquote' / 'biquote_symbols.json'

SESSION_ZONE = ZoneInfo('America/New_York')
SESSION_TIMEZONE = 'America/New_York'

ISO_CURRENCIES = frozenset(
    'AUD CAD CHF CNH CZK DKK EUR GBP HKD HUF ILS JPY MXN NOK NZD PLN RON SEK SGD THB TRY USD ZAR'
    ' AED SAR QAR KWD CNY INR KRW BRL CLP COP PEN ARS RUB BGN HRK ISK TWD IDR MYR PHP RSD UAH'
    .split())

# The service calls every index USD; these are the currencies the indices are quoted in.
INDEX_CURRENCY = {
    'AUS200': 'AUD', 'DE30': 'EUR', 'DXY': 'USD', 'FR40': 'EUR', 'HK50': 'HKD', 'JP225': 'JPY',
    'STOXX50': 'EUR', 'UK100': 'GBP', 'US30': 'USD', 'US30_X10': 'USD', 'US500': 'USD',
    'US500_X100': 'USD', 'USTEC': 'USD', 'USTEC_X100': 'USD',
}

# Metals and industrial commodities quoted as ``X<METAL><CURRENCY>``
METAL_PREFIX = 'X'

# Where a trading day ends and the next begins in a market that does not stop between them
DAY_TURN_HOUR = 17

# The weekly hours of US shares in New York time, and the shares quoted beyond the
# exchange's hours. Measured from the PyneSys history on 2026-12-27; a share that is not
# listed here counts as one quoted in the exchange's hours.
SHARE_PROFILE = 'share'
SHARE_HOURS: dict[str, list[list[str]]] = {
    SHARE_PROFILE: [[day, '09:30', day, '16:00'] for day in ('mon', 'tue', 'wed', 'thu', 'fri')],
    'share_morning': [[day, '06:00', day, '16:00'] for day in ('mon', 'tue', 'wed', 'thu', 'fri')],
    'share_day_and_night': [
        ['sun', '21:00', 'mon', '20:00'], ['mon', '21:00', 'tue', '20:00'], ['tue', '21:00', 'wed', '20:00'],
        ['wed', '21:00', 'thu', '20:00'], ['thu', '21:00', 'fri', '17:00']],
}
SHARE_PROFILE_OF = {
    **dict.fromkeys('BA BABA BAC BB BEKE BIDU BILI C FTNT FUTU JD LI NIO NTES PDD PYPL XPEV'.split(),
                    'share_morning'),
    **dict.fromkeys('AAPL AMD AMZN AVGO COST GOOGL INTC META MSFT NFLX NVDA ORCL TSLA TSM'.split(),
                    'share_day_and_night'),
}
SHARE_DECIMALS = 2
# The service lists shares it no longer quotes, whatever ``quotedWithinDays`` asks
SHARE_QUIET_DAYS = 7

# Seconds the quote stream is sampled, and the quotes a symbol needs for its sampled grid
# to count (a quote ending in a zero hides a decimal, so one quote proves nothing).
SAMPLE_SECONDS = 60
MIN_QUOTES = 20

WEEKDAY_NAMES = ('mon', 'tue', 'wed', 'thu', 'fri', 'sat', 'sun')

# A run that would drop symbols of the current table writes nothing unless given this:
# a quiet week or a catalogue hiccup must not silently shrink the curated table.
ALLOW_REMOVALS = '--allow-removals'


def classify(item: dict) -> tuple[str, str | None, str | None] | None:
    """The type, currency and base currency of a listed symbol, or ``None`` to skip it."""
    name, kind = item['name'], TYPES.get(item['type'])
    if kind is None or item.get('source') not in TARGET_SOURCES:
        return None
    if kind == 'forex':
        if len(name) != 6 or name[:3] not in ISO_CURRENCIES or name[3:] not in ISO_CURRENCIES:
            return None
        return kind, name[3:], name[:3]
    if kind == 'stock':
        # The catalogue files a few currency pairs under shares
        return None if len(name) == 6 else (kind, 'USD', None)
    if kind == 'index':
        return kind, INDEX_CURRENCY.get(name, item['currency']), None
    if len(name) == 6 and name.startswith(METAL_PREFIX) and name[3:] in ISO_CURRENCIES:
        return kind, name[3:], name[:3]
    return kind, item['currency'], None


def local_hour_cells(bars: list[RestBar]) -> tuple[dict[date, set[int]], date, date]:
    """The hours carrying a bar, per New York calendar day, and the window's first and last day."""
    days: dict[date, set[int]] = defaultdict(set)
    for bar in bars:
        moment = datetime.fromtimestamp(bar.timestamp / 1000, UTC).astimezone(SESSION_ZONE)
        days[moment.date()].add(moment.hour)
    return days, min(days), max(days)


def weekly_open_cells(bars: list[RestBar]) -> set[int]:
    """The regular week as open hour cells (``weekday * 24 + hour``, New York time)."""
    days, first, last = local_hour_cells(bars)
    complete = {day: hours for day, hours in days.items() if first < day < last and hours}
    cells: set[int] = set()
    midweek = [hours for day, hours in complete.items() if day.weekday() <= 3]
    if midweek:
        need = (len(midweek) + 1) // 2
        counts = Counter(hour for hours in midweek for hour in hours)
        for weekday in range(4):
            cells.update(weekday * 24 + hour for hour, seen in counts.items() if seen >= need)
    for day, hours in complete.items():
        if day.weekday() >= 4:
            cells.update(day.weekday() * 24 + hour for hour in hours)
    return cells


def cells_to_spans(cells: set[int]) -> list[list[str]]:
    """Merge open hour cells into ``[start_day, start, end_day, end]`` spans.

    A market open across the Sunday-to-Monday midnight is one span that wraps the week
    (``sun 17:00`` to ``fri 17:00``), not two spans with a false start at Monday 00:00.
    """
    spans: list[list[str]] = []
    index = 0
    while index < 168:
        if index not in cells:
            index += 1
            continue
        begin = index
        while index < 168 and index in cells:
            index += 1
        end_cell = index - 1
        end_hour = end_cell % 24 + 1
        end_day = end_cell // 24
        end = '23:59:59' if end_hour == 24 else f'{end_hour:02d}:00'
        spans.append([WEEKDAY_NAMES[begin // 24], f'{begin % 24:02d}:00', WEEKDAY_NAMES[end_day], end])
    if len(spans) > 1 and spans[0][:2] == ['mon', '00:00'] and spans[-1][3] == '23:59:59' \
            and spans[-1][2] == 'sun':
        last = spans.pop()
        spans[0][:2] = last[:2]
    return [piece for span in spans for piece in cut_at_day_turn(span)]


def cut_at_day_turn(span: list[str]) -> list[list[str]]:
    """Cut a span longer than a day into one piece per trading day.

    The forex week runs from Sunday to Friday without a stop, but it is five trading
    days, each from 17:00 to 17:00 New York. A runtime can only tell which day an
    evening bar belongs to when every trading day is a session of its own.
    """
    first, last = WEEKDAY_NAMES.index(span[0]), WEEKDAY_NAMES.index(span[2])
    begin = first * 24 + int(span[1][:2])
    end = last * 24 + (24 if span[3] == '23:59:59' else int(span[3][:2]))
    if end <= begin:
        end += 168
    pieces: list[list[str]] = []
    turn = begin - begin % 24 + DAY_TURN_HOUR
    if turn <= begin:
        turn += 24
    start_day, start = span[:2]
    while end - begin > 24:
        day = WEEKDAY_NAMES[turn // 24 % 7]
        pieces.append([start_day, start, day, f'{DAY_TURN_HOUR:02d}:00'])
        start_day, start, begin = day, f'{DAY_TURN_HOUR:02d}:00', turn
        turn += 24
    pieces.append([start_day, start, span[2], span[3]])
    return pieces


def share_is_quoted(rest: BiquoteRest, name: str) -> bool:
    """Whether the service still has fresh bars of a share."""
    bars = rest.ohlc(name, '1d', limit=1)
    return bool(bars) and bars[-1].timestamp / 1000 > time() - SHARE_QUIET_DAYS * 86_400


async def sample_quotes(names: list[str]) -> dict[str, list[float]]:
    """Collect the bid and ask prices the stream delivers for the symbols."""
    quotes: dict[str, list[float]] = defaultdict(list)

    def on_invocation(target: str, arguments: list) -> None:
        if target == 'ReceiveTick' and arguments:
            tick = arguments[0]
            quotes[tick['symbol']].extend((float(tick['bid']), float(tick['ask'])))

    hub = SignalRClient(HUB_URL, on_invocation=on_invocation, on_close=lambda reason: None)
    await hub.start()
    await hub.invoke('Subscribe', names)
    await asyncio.sleep(SAMPLE_SECONDS)
    await hub.stop()
    return quotes


def main() -> int:
    rest = BiquoteRest()
    listed: list[tuple[dict, tuple[str, str | None, str | None]]] = []
    skipped: list[str] = []
    for symbol_type in LISTED_TYPES:
        for item in rest.symbols(symbol_type, QUOTED_WITHIN_DAYS):
            classified = classify(item)
            if classified is None or (classified[0] == 'stock' and not share_is_quoted(rest, item['name'])):
                skipped.append(item['name'])
            else:
                listed.append((item, classified))

    previous = json.loads(OUTPUT.read_text('utf-8'))['symbols'] if OUTPUT.exists() else {}
    removed = sorted(set(previous) - {item['name'] for item, _ in listed})
    if removed and ALLOW_REMOVALS not in sys.argv[1:]:
        print(f"{len(removed)} symbols of the current table are missing from this run "
              f"(not quoted within {QUOTED_WITHIN_DAYS} days, or reclassified): {' '.join(removed)}")
        print(f"the table is left as it is; re-run with {ALLOW_REMOVALS} to drop them")
        return 1

    print(f"sampling the quote stream of {len(listed)} symbols for {SAMPLE_SECONDS} s ...")
    quotes = asyncio.run(sample_quotes([item['name'] for item, (kind, *_) in listed if kind != 'stock']))

    symbols: dict[str, dict] = {}
    profile_of: dict[str, tuple] = {}
    notes: list[str] = []
    for item, (kind, currency, base) in sorted(listed, key=lambda entry: entry[0]['name']):
        name = item['name']
        if kind == 'stock':
            symbols[name] = {
                'type': kind, 'description': item['description'], 'currency': currency,
                'mintick': 10.0 ** -SHARE_DECIMALS, 'pricescale': 10 ** SHARE_DECIMALS, 'pointvalue': 1.0,
                'profile': SHARE_PROFILE_OF.get(name, SHARE_PROFILE),
            }
            continue
        hourly = rest.ohlc(name, '1h')
        prices = [price for bar in hourly + rest.ohlc(name, '5m') + rest.ohlc(name, '1d')
                  for price in (bar.open, bar.high, bar.low, bar.close)]
        bar_rule = quote_decimals_from_mids(prices)
        sampled = quotes.get(name, [])
        quoted = measure_decimals(sampled)
        decimals = quoted if len(sampled) >= 2 * MIN_QUOTES else bar_rule
        if len(sampled) >= 2 * MIN_QUOTES and quoted != bar_rule:
            notes.append(f"{name}: {quoted} decimals in {len(sampled) // 2} quotes but "
                         f"{bar_rule} by the bars (the quotes win)")
        if decimals != item['digits']:
            notes.append(f"{name}: service says {item['digits']} digits, grid is {decimals} "
                         f"({len(sampled) // 2} quotes sampled)")
        cells = weekly_open_cells(hourly)
        spans = cells_to_spans(cells)
        profile_of[name] = tuple(tuple(span) for span in spans)
        symbols[name] = {
            'type': kind, 'description': item['description'], 'currency': currency,
            'mintick': 10.0 ** -decimals, 'pricescale': 10 ** decimals, 'pointvalue': 1.0,
        }
        if base:
            symbols[name]['basecurrency'] = base

    groups: dict[tuple, list[str]] = defaultdict(list)
    for name, spans in profile_of.items():
        groups[spans].append(name)
    profiles: dict[str, dict] = {}
    ordered = sorted(groups.items(), key=lambda pair: (-len(pair[1]), pair[1][0]))
    for number, (spans, members) in enumerate(ordered, 1):
        label = f"week_{number:02d}"
        profiles[label] = {'timezone': SESSION_TIMEZONE, 'spans': [list(span) for span in spans]}
        for member in members:
            symbols[member]['profile'] = label
    for label, spans in SHARE_HOURS.items():
        profiles[label] = {'timezone': SESSION_TIMEZONE, 'spans': spans}
        if label != SHARE_PROFILE:
            profiles[label]['daily'] = SHARE_PROFILE

    document = {
        'measured': datetime.now(UTC).strftime('%Y-%m-%d'),
        'profiles': profiles,
        'symbols': dict(sorted(symbols.items())),
    }
    OUTPUT.write_text(json.dumps(document, indent=1, ensure_ascii=False) + '\n', encoding='utf-8')

    print(f"{len(symbols)} symbols, {len(profiles)} session profiles -> {OUTPUT}")
    for label, profile in profiles.items():
        members = [name for name, entry in symbols.items() if entry['profile'] == label]
        print(f"\n{label} ({len(members)}): {' '.join(members[:14])}{' ...' if len(members) > 14 else ''}")
        for span in profile['spans']:
            print('   ', ' '.join(span))
    print(f"\nskipped {len(skipped)} listed symbols of other sources or kinds")
    for note in notes:
        print('note:', note)
    return 0


if __name__ == '__main__':
    sys.exit(main())

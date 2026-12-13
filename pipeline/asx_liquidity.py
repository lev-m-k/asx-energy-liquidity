"""
ASX Energy - liquidity rules, clean daily files and daily QA
============================================================

Turns the raw files written by asx_ticker_history.py into clean, classified daily files
(what asx_buckets.py builds the monthly tables from) and keeps a daily QA table that says
which days to use and flags any day where the rules below stop holding.

THE RULES - worked out by checking the ticker against ASX's own tradelog and end-of-day
records (18-20 Nov 2026). Each one is monitored every day in clean/daily_qa.csv.
  R1 Book     Each ticker book message is a full snapshot of the best bid and ask; a blank
              side means no order. Evidence: 98% of two-sided messages repeat one side of
              the previous message unchanged, which only full snapshots do.
  R2 Session  10:00:00-16:00:00 Sydney. ASX's end-of-day bid/ask is the book at the 16:00
              close; book messages after 16:00 are marked out of session.
  R3 Quotes   A quote on the wrong side of the market is ignored as an error order: an ask
              below half the day's settlement, or a bid above 1.5x it (e.g. HNZ2028 offered
              at $18 against $96.50 on 18 Nov 2026 - it was hit ~14 times and every trade was
              cancelled). Such an order can't rest in a real book: it would trade at once.
              Passive wide quotes (a low bid, a high ask) are always kept, however far from
              settlement - they are what illiquidity looks like. Caps (G, R codes) are exempt.
              The row stays (it still tells us the rest of the book at that moment, e.g. that
              there was no bid), but the error order moves out of bid/ask into 'ignored'.
  R4 Trades   A ticker trade is on-screen turnover only if it pairs with an on-screen (N)
              tradelog trade, same code and price within +/-1 second: one-for-one with the
              same volume, or as split fills (the ticker shows one trade per aggressive
              order, the tradelog one row per fill; the volumes must add up). There is no
              looser time window: the two sources' clocks agree to the second, and a wider
              window could pair two different trades. Everything else is excluded: strip legs
              (some shown at $0), cancelled error trades (only the live ticker has them) and
              block trades (never in the ticker anyway).
  R5 Side     A trade at the ask of the book as at the end of the PREVIOUS second is
              buyer-initiated, at the bid seller-initiated, otherwise unsigned. Timestamps
              are to the second and, within a second, the feed doesn't list messages in the
              order they happened. Example: the book is 100.00/100.25 at 10:30:04; at 10:30:05
              a buyer takes the whole 100.25 offer and the ask moves to 100.50. Both messages
              say 10:30:05, and if the book update is listed first, "the last message before
              the trade" shows an ask of 100.50 - the trade looks like it happened inside the
              spread. The book at the end of 10:30:04 shows the ask it really took: a buy.
              This rule puts 90% of on-screen trades exactly at a quote, against 68% using
              the last message before the trade. That is the paper's definition
              (sign_method = "quote"). The other ~10% aren't at the bid or ask - electricity
              spreads are several ticks wide, unlike bond futures - so they get the standard
              fallbacks (Lee and Ready 1991), tried in this order:
                same-second quote  the price is a bid or ask posted within the trade's own
                                   second (an order placed and hit in the same second)
                outside quote      below the bid = sell, above the ask = buy (a large order
                                   ate through more than the best price level)
                midpoint           inside the spread: above the midpoint = buy, below = sell
                tick               at the midpoint or with no quote: up from the contract's
                                   previous on-screen trade = buy, down = sell, unchanged =
                                   same as the last change
              To follow the paper strictly, count only sign_method == "quote" as signed.
              Every on-screen trade counts in turnover either way.
  R6 Days     A day is used (daily_qa use_day = yes) unless its data is incomplete or wrong:
                no book messages        no trading that day (e.g. King's Birthday 2025)
                no tradelog             on-screen trades can't be told apart
                ticker incomplete       over 5% of the tradelog's on-screen trades missing
                                        from the ticker (15 Jul 2025, 19 Aug 2026)
                ticker has extra trades over 5% of ticker trades unknown to the tradelog
                                        (30 Jan 2026: its file looks like 29 and 30 Jan together)
              Quiet days, volatile days and days with error trades are kept: they are the
              liquidity being measured, and their bad rows are already handled by R3/R4.
              Ticker messages dated another day are left out of the day's files (and counted
              in msgs_other_day). Decisions made by hand go in DAY_OVERRIDES. Exports and the
              5-minute buckets skip days with use_day = no; nothing is deleted.
Known gap: the ticker doesn't always show an order being withdrawn. At the 16:00 check about
one base-load contract a day still shows an order ASX's close doesn't have; from Oct 2026 a
batch of SA cap orders (GS, 2027-29) posted around 11:30 each day is never shown withdrawn,
so the cap book can show phantom one-sided orders in the afternoon.
Change a rule and bump RULES_VERSION: `clean` then rebuilds every day automatically.
Change a QA threshold or DAY_OVERRIDES and the next run re-applies it to every day (no rebuild).

Commands
  python asx_liquidity.py clean     clean files + QA for new or changed days (the default;
                                    asx_buckets.py runs it first)
  python asx_liquidity.py export --start 20250101 --end 20250331
                                    merge clean daily files into single CSVs (for Excel),
                                    leaving out days with use_day = no (--all-days keeps them).
                                    No dates = everything, saved as *_all.csv and replaced
                                    each run; with dates, *_<first>_<last>.csv

Layout (under ticker_history/, next to raw/)
  clean/trades/<yyyy>/<yyyymmdd>.csv   on-screen trades only (R4), with buy/sell (R5) -
                                       ready to use, no filtering needed
  clean/excluded_trades/<yyyy>/<yyyymmdd>.csv
                                       every other ticker trade, with the reason it was left
                                       out (strip leg, zero price, off-market, unexplained...)
  clean/quotes/<yyyy>/<yyyymmdd>.csv   every book message, filtered (R1-R3)
  clean/daily_qa.csv                   one row per day (QA_GUIDE says what each column means):
                                       use_day (R6) and why, issues and events, and the counts
                                       the decisions and flags are made from
  export/, liquidity.log
"""

import argparse
import csv
import io
import logging
import os
import re
import sys
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))   # the pipeline folder
from asx_config import DATA_DIR  # noqa: E402  paths come from config.json
ASX_DIR = str(DATA_DIR)
from run_all_updates import (  # noqa: E402  contract code parsers
    parse_code_tradelog, oi_parse_options_code, QUARTER_END_MONTH, STRIP_PERIOD_MAP, PERIOD_SHORT,
)
from asx_ticker_history import (  # noqa: E402  file layout and helpers (same folder)
    ROOT, ANCHORS, LOGGER, scan_raw, read_csv, write_csv, retry_locked, setup_logging,
)

# ==============================================================
# CONFIG
# ==============================================================
RULES_VERSION = "7"

SESSION_OPEN, SESSION_CLOSE = "100000", "160000"   # R2, HHmmss Sydney
SUSPECT_GAP = 0.50                                  # R3: ask < (1-gap) x settle, bid > (1+gap) x settle
CAP_LETTERS = ("G", "R")                            # R3 exemption: $300 cap quarters / strips
OFF_MARKET_TRADE = 0.25                             # R4 label for ticker-only trades
ON_SCREEN_MATCHES = ("exact", "split fills")      # R4

# R6: a day is left out (use_day = no) when the ticker is clearly incomplete or wrong
EXCLUDE_MISSING_PCT = 5.0       # tradelog on-screen trades missing from the ticker, % of them
EXCLUDE_EXTRA_PCT = 5.0         # ticker trades the tradelog doesn't know ('unexplained'), % of them
EXCLUDE_MIN_TRADES = 10         # ...and at least this many, so one odd trade on a quiet day can't
# Decisions made by hand, applied on the next run: {"yyyymmdd": ("exclude" or "use", "why")}
DAY_OVERRIDES = {
    # "20260330": ("use", "snapshot test 89.6% but every other check normal"),
}

# QA: a day breaking one of these gets a note in daily_qa.csv 'issues' (still used)
QA_MAX_UNEXPLAINED_PCT = 1.0    # ticker trades matching nothing
QA_MIN_SIGNED_PCT = 60.0        # R5 still works (quiet days run 60-80%; the median day is 87%)
QA_MIN_SNAPSHOT_PCT = 90.0      # R1 still holds
QA_MIN_CLOSE_MATCH_PCT = 60.0   # ticker book at 16:00 vs ASX end-of-day bid/ask
QA_MIN_SAMPLE = 50              # pairs / contracts / trades needed before a % is judged


# ==============================================================
# SMALL HELPERS
# ==============================================================

def _int(v):
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return 0


def _f(v):
    try:
        return float(v) if v not in ("", None) else None
    except ValueError:
        return None


def _price(v):
    x = _f(v)
    return round(x, 4) if x is not None else None


def _sod(dt14):
    """Seconds since midnight from yyyyMMddHHmmss (or HHmmss)."""
    t = dt14[-6:]
    try:
        return int(t[:2]) * 3600 + int(t[2:4]) * 60 + int(t[4:6])
    except ValueError:
        return -1


def _shift(dt14, seconds):
    try:
        return (datetime.strptime(dt14, "%Y%m%d%H%M%S") + timedelta(seconds=seconds)).strftime("%Y%m%d%H%M%S")
    except ValueError:
        return dt14


def _pct(a, b):
    return round(100 * a / b, 1) if b else ""


def _in_session(dt14):
    return 1 if SESSION_OPEN <= dt14[8:14] <= SESSION_CLOSE else 0


def clean_path(root, kind, ds):
    return os.path.join(root, "clean", kind, ds[:4], f"{ds}.csv")


def qa_path(root):
    return os.path.join(root, "clean", "daily_qa.csv")


# ==============================================================
# CONTRACT CODES
# ==============================================================

_OPT_ALT = re.compile(r"^([A-Z]{3}\d{4})([CP])(\d{7})$")   # tradelog style BNM2025C0016000
_FUT_F = re.compile(r"^([A-Z]{3}\d{4})F$")                  # tradelog display code HNM2026F
_OPTION = re.compile(r"^[A-Z]{3}\d{11}[CP]?$")              # ticker / EOD style BNM20250016000C


def norm_code(code):
    """One spelling per contract across ticker, tradelog and end-of-day files."""
    c = code.strip().upper()
    m = _OPT_ALT.match(c)
    if m:
        return m.group(1) + m.group(3) + m.group(2)
    m = _FUT_F.match(c)
    return m.group(1) if m else c


def is_cap(code):
    return norm_code(code)[:1] in CAP_LETTERS


def _option_period_year(code):
    p_char, m_char = code[0], code[2]
    try:
        year = int(code[3:7])
    except ValueError:
        return "", ""
    if p_char == "B" and m_char in QUARTER_END_MONTH:
        return f"Q{(QUARTER_END_MONTH[m_char] - 1) // 3 + 1}", year
    if p_char == "H" and m_char in STRIP_PERIOD_MAP:
        period = STRIP_PERIOD_MAP[m_char]
        return PERIOD_SHORT.get(period, period), year
    return "", year


CLASS_FIELDS = ["product", "load", "state", "period", "year", "option_type", "strike"]
_class_cache, _hours_cache = {}, {}


def classify(code):
    c = norm_code(code)
    if c in _class_cache:
        return _class_cache[c]
    out = dict.fromkeys(CLASS_FIELDS, "")
    if _OPTION.match(c):
        info = oi_parse_options_code(c)
        if info:
            period, year = _option_period_year(c)
            out.update(product="Option", load=info["product_type"], state=info["state"],
                       period=period, year=year, strike=info["strike"],
                       option_type={"C": "Call", "P": "Put"}.get(c[-1], ""))
    else:
        p = parse_code_tradelog(c)
        if p["Product"]:
            out.update(product=p["Product"], load=p["Load"] or "", state=p["Location"] or "",
                       period=p["Period"] or "", year=p["Year"] or "")
    _class_cache[c] = out
    return out


def contract_hours(code):
    """Contract MWh per lot from the code (used when the tradelog has no row for the trade)."""
    c = norm_code(code)
    if c not in _hours_cache:
        _hours_cache[c] = parse_code_tradelog(c).get("Contract MWh") or ""
    return _hours_cache[c]


# ==============================================================
# THE RULES
# ==============================================================

def day_settles(ticker_rows, eod_rows):
    """Settlement price per code: the ticker's last settle message, else end-of-day."""
    out = {}
    for r in eod_rows or []:
        v = _f(r.get("settle"))
        if v and v > 0:
            out[r["code"]] = v
    for r in sorted((r for r in ticker_rows if r["type"] == "settle"),
                    key=lambda r: (r["dataset"], int(r["seq"]))):
        v = _f(r["settle"])
        if v and v > 0:
            out[r["code"]] = v
    return out


QUOTE_COLUMNS = (["datetime", "date", "time", "seq", "market", "code"] + CLASS_FIELDS +
                 ["bid", "bid_size", "ask", "ask_size", "quote_type", "spread", "midpoint",
                  "depth", "ignored", "in_session"])


def suspect_side(k, price, settle, code):
    """R3: an order on the wrong side of the market (it would have traded at once)."""
    if not settle or is_cap(code):
        return False
    return price < settle * (1 - SUSPECT_GAP) if k == "ask" else price > settle * (1 + SUSPECT_GAP)


def clean_quotes(book_rows, settles):
    """R1-R3: one row per book message. bid/ask hold usable orders only (blank = no order,
    R1); an R3 error order is moved to 'ignored' (e.g. "ask 18 x 20") so it can't be used
    by accident, while the row still records the rest of the book at that moment."""
    out = []
    for r in book_rows:
        code, settle = r["code"], settles.get(r["code"])
        side, ignored = {}, []
        for k in ("bid", "ask"):
            p, size = _f(r[k]), _f(r[f"{k}_size"])
            if not p or not size:                                    # R1: blank = no order
                side[k] = ("", "")
            elif suspect_side(k, p, settle, code):                   # R3: error order
                side[k] = ("", "")
                ignored.append(f"{k} {r[k]} x {r[f'{k}_size']}")
            else:
                side[k] = (r[k], r[f"{k}_size"])
        (bid, bsz), (ask, asz) = side["bid"], side["ask"]
        spread = mid = depth = ""
        if bid and ask:
            b, a = float(bid), float(ask)
            if a >= b:
                qt = "Two-sided"
                spread, mid = round(a - b, 6), round((a + b) / 2, 6)
                depth = (float(bsz) + float(asz)) / 2
            else:
                qt = "Crossed"
        else:
            qt = "Bid only" if bid else "Ask only" if ask else "Empty"
        out.append({**{k: r[k] for k in ("datetime", "date", "time", "seq", "code")},
                    **classify(code), "market": r["dataset"].replace("ticker_", ""),
                    "bid": bid, "bid_size": bsz, "ask": ask, "ask_size": asz, "quote_type": qt,
                    "spread": spread, "midpoint": mid, "depth": depth,
                    "ignored": "; ".join(ignored), "in_session": _in_session(r["datetime"])})
    return out


def book_index(quotes):
    """Per code: (seconds-of-day list, [(bid, ask, bid_size, ask_size)]) in stream order."""
    idx = defaultdict(lambda: ([], []))
    for q in quotes:
        sods, states = idx[q["code"]]
        sods.append(_sod(q["datetime"]))
        states.append((_price(q["bid"]), _price(q["ask"]), _f(q["bid_size"]), _f(q["ask_size"])))
    return idx


def book_before(idx, code, sod):
    """R5: the book as at the end of the previous second (None if no message yet)."""
    if code not in idx:
        return None
    sods, states = idx[code]
    i = bisect_left(sods, sod) - 1
    return states[i] if i >= 0 else None


def books_in_second(idx, code, sod):
    """Every book state published within the trade's own second."""
    if code not in idx:
        return []
    sods, states = idx[code]
    return states[bisect_left(sods, sod):bisect_right(sods, sod)]


def sign_trade(px, bid, ask, same_second, tick_dir):
    """R5 and its fallbacks. Returns (direction, sign_method)."""
    if px is None:
        return "", ""
    if ask is not None and px == ask:
        return "buy", "quote"
    if bid is not None and px == bid:
        return "sell", "quote"
    at_ask = any(s[1] == px for s in same_second)
    at_bid = any(s[0] == px for s in same_second)
    if at_ask != at_bid:
        return ("buy" if at_ask else "sell"), "same-second quote"
    if ask is not None and px > ask:
        return "buy", "outside quote"
    if bid is not None and px < bid:
        return "sell", "outside quote"
    if bid is not None and ask is not None and px != (bid + ask) / 2:
        return ("buy" if px > (bid + ask) / 2 else "sell"), "midpoint"
    if tick_dir:
        return tick_dir, "tick"
    return "", ""


def classify_trades(trades, tradelog, settles):
    """R4. Returns ({(dataset, seq): (match, tradelog_type, tradelog_row)},
    tradelog rows never found in the ticker)."""
    keyed = [((r["dataset"], r["seq"]), r) for r in trades]
    if tradelog is None:
        return {k: ("no tradelog", "", None) for k, _ in keyed}, []
    labels, used = {}, set()

    pool = defaultdict(list)                       # 1. exact (second +/-1)
    for i, r in enumerate(tradelog):
        pool[(norm_code(r["code"]), r["datetime"], _price(r["price"]), _int(r["volume"]))].append(i)
    for k, r in keyed:
        code, px, vol = norm_code(r["code"]), _price(r["price"]), _int(r["volume"])
        for dt in (r["datetime"], _shift(r["datetime"], -1), _shift(r["datetime"], 1)):
            free = [i for i in pool.get((code, dt, px, vol), []) if i not in used]
            if free:
                used.add(free[0])
                labels[k] = ("exact", tradelog[free[0]]["trade_type"], tradelog[free[0]])
                break

    rest = {k: r for k, r in keyed if k not in labels}
    by_sec = defaultdict(list)                     # 2. split fills: same total volume
    for i, r in enumerate(tradelog):
        if i not in used:
            by_sec[(norm_code(r["code"]), _sod(r["datetime"]), _price(r["price"]))].append(i)
    groups = defaultdict(list)
    for k, r in rest.items():
        groups[(norm_code(r["code"]), _sod(r["datetime"]), _price(r["price"]))].append(k)
    for (code, s, px), ks in groups.items():
        vol = sum(_int(rest[k]["volume"]) for k in ks)
        for off in (0, -1, 1):
            idx = [i for i in by_sec.get((code, s + off, px), []) if i not in used]
            if idx and sum(_int(tradelog[i]["volume"]) for i in idx) == vol:
                used.update(idx)
                tt = Counter(tradelog[i]["trade_type"] for i in idx).most_common(1)[0][0]
                for k in ks:
                    labels[k] = ("split fills", tt, tradelog[idx[0]])
                break

    by_code = defaultdict(list)
    for i, r in enumerate(tradelog):
        if i not in used:
            by_code[norm_code(r["code"])].append(i)

    for k, r in rest.items():                      # 3. zero price / 4. off-market / 5. unexplained
        if k in labels:
            continue
        px = _f(r["price"])
        if px == 0:     # strip leg shown at $0: use up same-code rows within 2 s (Z first)
            s = _sod(r["datetime"])
            cands = sorted((i for i in by_code.get(norm_code(r["code"]), [])
                            if i not in used and abs(_sod(tradelog[i]["datetime"]) - s) <= 2),
                           key=lambda i: (tradelog[i]["trade_type"] != "Z",
                                          abs(_sod(tradelog[i]["datetime"]) - s)))
            got, first = 0, None
            for i in cands:
                if got >= _int(r["volume"]):
                    break
                used.add(i)
                got += _int(tradelog[i]["volume"])
                first = i if first is None else first
            lr = tradelog[first] if first is not None else None
            labels[k] = ("zero price", lr["trade_type"] if lr else "", lr)
        elif px and settles.get(r["code"]) and abs(px / settles[r["code"]] - 1) > OFF_MARKET_TRADE:
            labels[k] = ("off-market", "", None)
        else:
            labels[k] = ("unexplained", "", None)
    return labels, [r for i, r in enumerate(tradelog) if i not in used]


TRADE_COLUMNS = (["datetime", "date", "time", "seq", "market", "code"] + CLASS_FIELDS +
                 ["price", "volume", "hours", "mwh", "match", "direction", "sign_method",
                  "bid_before", "ask_before", "in_session"])
EXCLUDED_COLUMNS = (["datetime", "date", "time", "seq", "market", "code"] + CLASS_FIELDS +
                    ["price", "volume", "hours", "mwh", "reason", "tradelog_type", "in_session"])
_TYPE_REASON = {"Z": "strip leg", "B": "block", "E": "EFP"}


def exclusion_reason(match, tradelog_type):
    """Why a ticker trade isn't on-screen turnover (R4)."""
    if match in ON_SCREEN_MATCHES:      # paired with a tradelog trade that isn't on-screen
        return _TYPE_REASON.get(tradelog_type, f"tradelog type {tradelog_type or '?'}")
    return {"zero price": "zero price (strip leg)", "off-market": "off-market (cancelled?)"}.get(match, match)


def snapshot_stats(book_rows):
    """R1 monitor: consecutive two-sided messages (same code) repeating one side exactly."""
    pairs = repeats = 0
    last = {}
    for r in book_rows:
        prev = last.get(r["code"])
        last[r["code"]] = r
        if prev and prev["bid"] and prev["ask"] and r["bid"] and r["ask"]:
            pairs += 1
            same_b = (prev["bid"], prev["bid_size"]) == (r["bid"], r["bid_size"])
            same_a = (prev["ask"], prev["ask_size"]) == (r["ask"], r["ask_size"])
            repeats += same_b != same_a          # exactly one side repeated
    return pairs, repeats


def close_compare(idx, quotes, eod_rows, ds):
    """R2 monitor: the clean book as at 16:00 vs ASX's end-of-day bid/ask, per contract
    that had book messages that day."""
    close = _sod(SESSION_CLOSE)
    times = defaultdict(list)
    for q in quotes:
        times[q["code"]].append(q["time"])
    out = []
    for e in eod_rows or []:
        code = e["code"]
        if code not in idx:
            continue
        sods, states = idx[code]
        i = bisect_right(sods, close) - 1
        tb, ta, tbs, tas = states[i] if i >= 0 else (None, None, None, None)
        eb = _price(e["bid"]) if _f(e["bid"]) and _f(e["bid_size"]) else None
        ea = _price(e["ask"]) if _f(e["ask"]) and _f(e["ask_size"]) else None
        if (tb, ta) == (eb, ea):
            cat = "same"
        elif (tb is not None and eb is None) or (ta is not None and ea is None):
            cat = "ticker shows an order the end-of-day book doesn't"
        elif (eb is not None and tb is None) or (ea is not None and ta is None):
            cat = "end-of-day shows an order the ticker doesn't"
        else:
            cat = "prices differ"
        out.append({"date": ds, "code": code, "category": cat,
                    "ticker_time": times[code][i] if i >= 0 else "",
                    "ticker_bid": tb if tb is not None else "", "ticker_bid_size": tbs or "",
                    "ticker_ask": ta if ta is not None else "", "ticker_ask_size": tas or "",
                    "eod_bid": eb if eb is not None else "", "eod_bid_size": e["bid_size"] if eb else "",
                    "eod_ask": ea if ea is not None else "", "eod_ask_size": e["ask_size"] if ea else ""})
    return out


# ==============================================================
# ONE DAY
# ==============================================================

def _ticker_rows(held, ds):
    """The day's ticker messages, and how many in the file are dated another day (left out:
    a file holding two days would otherwise mix two order books - R6)."""
    rows, other_day = [], 0
    for dataset in ANCHORS:
        if (dataset, ds) in held:
            for r in read_csv(held[(dataset, ds)]):
                if r["datetime"][:8] != ds:
                    other_day += 1
                    continue
                r["dataset"] = dataset
                rows.append(r)
    return rows, other_day


def _eod_rows(held, ds):
    rows = []
    for dataset in ("eod_futures", "eod_options"):
        if (dataset, ds) in held:
            rows += read_csv(held[(dataset, ds)])
    return rows


def _tradelog_for_matching(held, ds):
    """The day's tradelog, minus option trades when the options ticker wasn't downloaded
    (otherwise every option trade would look 'missing from the ticker')."""
    if ("tradelog", ds) not in held:
        return None
    rows = read_csv(held[("tradelog", ds)])
    if ("ticker_options", ds) not in held:
        rows = [r for r in rows if not _OPTION.match(norm_code(r["code"]))]
    return rows


# daily_qa.csv, column by column, in reading order: (column, group, what it means).
# The groups add up: each total is followed by its parts.
QA_GUIDE = [
    ("date", "Day", "Trading day, yyyymmdd."),
    ("use_day", "Day", "yes = use this day. no = its data is incomplete or wrong (rule R6); the monthly tables "
                       "and exports skip it."),
    ("why_excluded", "Day", "Why use_day is no."),
    ("issues", "Day", "Worth a look. The day is still used unless use_day says no."),
    ("events", "Day", "Already handled by the rules, e.g. cancelled error trades taken out."),
    ("ticker_trades", "Trades", "Every trade message in the live ticker, all products."),
    ("ticker_onscreen", "Trades", "Of those, paired with an on-screen (N) tradelog trade: the rows of clean trades."),
    ("onscreen_lots", "Trades", "Lots in ticker_onscreen."),
    ("ticker_off_market", "Trades",
     "No tradelog row and more than 25% from settlement: error trades ASX cancelled. Excluded."),
    ("ticker_unexplained", "Trades",
     "No tradelog row, within 25% of settlement. Excluded. Over 5% (and 10+) takes the day out."),
    ("tradelog_onscreen", "Trades", "On-screen (N) rows in ASX's tradelog (fills, so compare lots, not rows)."),
    ("tradelog_onscreen_missing", "Trades",
     "N rows the ticker never showed. Expect 0. Over 5% (and 10+) takes the day out."),
    ("onscreen_lots_gap", "Trades",
     "Tradelog on-screen lots the ticker showed minus onscreen_lots. Expect 0."),
    ("pct_at_quote", "Trades",
     "% of ticker_onscreen at the bid or ask before (the RBA paper's rule). Under 60% (with 20+ trades) is an issue."),
    ("book_msgs", "Order book", "Book messages = rows of clean quotes."),
    ("book_ignored", "Order book", "Messages with an error order on the wrong side of the market, moved to 'ignored'."),
    ("snapshot_pairs", "Order book", "Back-to-back two-sided messages for the same contract."),
    ("snapshot_pct", "Order book",
     "% of those pairs where exactly one side repeats. ~97% = every message is a full snapshot. Under 90% is an issue."),
    ("msgs_other_day", "Order book",
     "Ticker messages in the day's file that are dated another day: left out of everything."),
    ("close_contracts", "16:00 book", "Contracts with book messages, compared with ASX's end-of-day bid and ask."),
    ("close_match_pct", "16:00 book",
     "% of those where our book at 16:00 equals ASX's close. About 92% is normal; under 60% is an issue."),
    ("rules_version", "Version", "Rules version the day was cleaned with."),
]
QA_COLUMNS = [c for c, _, _ in QA_GUIDE]



def clean_day(held, ds):
    """Apply R1-R6 to one day. Returns (trade rows, quote rows, QA row)."""
    ticker, other_day = _ticker_rows(held, ds)
    eod = _eod_rows(held, ds)
    tradelog = _tradelog_for_matching(held, ds)
    settles = day_settles(ticker, eod)

    book = sorted((r for r in ticker if r["type"] == "book"), key=lambda r: (r["dataset"], int(r["seq"])))
    quotes = clean_quotes(book, settles)
    idx = book_index(quotes)

    raw_trades = [r for r in ticker if r["type"] == "trade"]
    labels, missing = classify_trades(raw_trades, tradelog, settles)
    trades = []
    last_px, last_tick = {}, {}          # per contract, for the tick test
    for r in sorted(raw_trades, key=lambda r: (r["datetime"], r["dataset"], int(r["seq"]))):
        match, tt, lr = labels[(r["dataset"], r["seq"])]
        on = tt == "N" and match in ON_SCREEN_MATCHES
        direction = method = bid_b = ask_b = ""
        if on:
            code, sod, px = r["code"], _sod(r["datetime"]), _price(r["price"])
            st = book_before(idx, code, sod)
            bid_b, ask_b = (st[0], st[1]) if st else (None, None)
            prev = last_px.get(code)
            tick = ("buy" if px > prev else "sell") if prev is not None and px != prev else last_tick.get(code, "")
            direction, method = sign_trade(px, bid_b, ask_b, books_in_second(idx, code, sod), tick)
            last_px[code] = px
            if tick:
                last_tick[code] = tick
        hours = (lr.get("hours") if lr and _f(lr.get("hours")) else "") or contract_hours(r["code"])
        trades.append({**{k: r[k] for k in ("datetime", "date", "time", "seq", "code", "price", "volume")},
                       **classify(r["code"]), "market": r["dataset"].replace("ticker_", ""),
                       "hours": hours, "mwh": _int(r["volume"]) * (_f(hours) or 0) if hours else "",
                       "match": match, "tradelog_type": tt, "on_screen": on,
                       "reason": "" if on else exclusion_reason(match, tt),
                       "direction": direction, "sign_method": method,
                       "bid_before": "" if bid_b in ("", None) else bid_b,
                       "ask_before": "" if ask_b in ("", None) else ask_b,
                       "in_session": _in_session(r["datetime"])})

    close = close_compare(idx, quotes, eod, ds)
    pairs, repeats = snapshot_stats(book)
    on_rows = [t for t in trades if t["on_screen"]]
    m = Counter(t["match"] for t in trades)
    tl_n = [r for r in tradelog or [] if r["trade_type"] == "N"]
    missing_n = [r for r in missing if r["trade_type"] == "N"]
    methods = Counter(t["sign_method"] for t in on_rows)
    n_on = len(on_rows)
    qa = {
        "date": ds, "rules_version": RULES_VERSION,
        "ticker_trades": len(trades), "ticker_onscreen": n_on,
        "onscreen_lots": sum(_int(t["volume"]) for t in on_rows),
        "ticker_off_market": m["off-market"], "ticker_unexplained": m["unexplained"],
        "tradelog_onscreen": len(tl_n), "tradelog_onscreen_missing": len(missing_n),
        "pct_at_quote": _pct(methods["quote"], n_on),
        "book_msgs": len(quotes), "book_ignored": sum(1 for q in quotes if q["ignored"]),
        "snapshot_pairs": pairs, "snapshot_pct": _pct(repeats, pairs),
        "msgs_other_day": other_day,
        "close_contracts": len(close),
        "close_match_pct": _pct(sum(1 for c in close if c["category"] == "same"), len(close)),
    }
    qa["onscreen_lots_gap"] = (sum(_int(r["volume"]) for r in tl_n) - sum(_int(r["volume"]) for r in missing_n)
                               - qa["onscreen_lots"]) if tradelog is not None else ""
    qa["issues"], qa["events"] = qa_flags(qa, tradelog is not None)
    qa["use_day"], qa["why_excluded"] = day_decision(qa)
    return trades, quotes, qa


def _n(q, k):
    """A QA count as a number, whether the row is fresh or read back from daily_qa.csv."""
    return _f(q.get(k)) or 0


def qa_flags(q, has_tradelog):
    """'issues' = worth a look (the day is still used unless day_decision says otherwise);
    'events' = already handled by the rules."""
    issues, events = [], []
    if not has_tradelog:
        issues.append("no tradelog")
    if not _n(q, "book_msgs"):
        issues.append("no book messages")
    if _n(q, "tradelog_onscreen_missing"):
        issues.append(f"{_n(q, 'tradelog_onscreen_missing'):.0f} on-screen trades missing from ticker")
    if (_n(q, "ticker_trades")
            and 100 * _n(q, "ticker_unexplained") / _n(q, "ticker_trades") > QA_MAX_UNEXPLAINED_PCT):
        issues.append(f"{_n(q, 'ticker_unexplained'):.0f} unexplained trades")
    if _n(q, "onscreen_lots_gap"):
        issues.append(f"on-screen lots differ from the tradelog by {_n(q, 'onscreen_lots_gap'):.0f}")
    if _n(q, "ticker_onscreen") >= 20 and _n(q, "pct_at_quote") < QA_MIN_SIGNED_PCT:
        issues.append(f"only {_n(q, 'pct_at_quote')}% of trades at the bid or ask")
    if _n(q, "snapshot_pairs") >= QA_MIN_SAMPLE and _n(q, "snapshot_pct") < QA_MIN_SNAPSHOT_PCT:
        issues.append(f"book messages may not be full snapshots ({_n(q, 'snapshot_pct')}%)")
    if _n(q, "close_contracts") >= QA_MIN_SAMPLE and _n(q, "close_match_pct") < QA_MIN_CLOSE_MATCH_PCT:
        issues.append(f"16:00 book matches end-of-day for only {_n(q, 'close_match_pct')}%")
    if _n(q, "msgs_other_day"):
        issues.append(f"{_n(q, 'msgs_other_day'):.0f} ticker messages dated another day left out")
    if _n(q, "ticker_off_market"):
        events.append(f"{_n(q, 'ticker_off_market'):.0f} off-market trades excluded (cancelled?)")
    if _n(q, "book_ignored"):
        events.append(f"{_n(q, 'book_ignored'):.0f} wrong-side quotes ignored (error orders?)")
    return "; ".join(issues), "; ".join(events)


def day_decision(q):
    """R6: (use_day, why_excluded). Only incomplete or wrong data takes a day out."""
    hand = DAY_OVERRIDES.get(q["date"])
    if hand:
        verdict, why = hand
        return ("no", f"by hand: {why}") if verdict == "exclude" else ("yes", "")
    issues = (q.get("issues") or "").split("; ")
    if not _n(q, "book_msgs"):
        return "no", "no trading (no book messages)"
    if "no tradelog" in issues:
        return "no", "no tradelog - on-screen trades can't be identified"
    missing, n_tl = _n(q, "tradelog_onscreen_missing"), _n(q, "tradelog_onscreen")
    if missing >= EXCLUDE_MIN_TRADES and 100 * missing / n_tl > EXCLUDE_MISSING_PCT:
        return "no", (f"ticker incomplete: {missing:.0f} of {n_tl:.0f} on-screen trades "
                      f"({100 * missing / n_tl:.0f}%) missing")
    extra, n_tk = _n(q, "ticker_unexplained"), _n(q, "ticker_trades")
    if extra >= EXCLUDE_MIN_TRADES and 100 * extra / n_tk > EXCLUDE_EXTRA_PCT:
        return "no", (f"ticker has trades the tradelog doesn't: {extra:.0f} of {n_tk:.0f} "
                      f"({100 * extra / n_tk:.0f}%)")
    return "yes", ""


def refresh_decisions(qa):
    """Re-derive issues, events and use_day for every day from its stored counts, so a new QA
    threshold or DAY_OVERRIDES entry applies straight away, without re-cleaning."""
    for q in qa.values():
        had_tradelog = "no tradelog" not in (q.get("issues") or "").split("; ")
        q["issues"], q["events"] = qa_flags(q, had_tradelog)
        q["use_day"], q["why_excluded"] = day_decision(q)


def used_days(root, days):
    """The days in `days` that R6 keeps (days not cleaned yet are kept)."""
    qa = load_qa(root)
    return [d for d in days if qa.get(d, {}).get("use_day", "yes") != "no"]


# ==============================================================
# CLEAN (incremental)
# ==============================================================

def load_qa(root):
    path = qa_path(root)
    if not os.path.exists(path):
        return {}
    rows = {}
    for r in read_csv(path):
        rows[r["date"]] = r
    return rows


def _qa_header(root):
    with open(qa_path(root), newline="", encoding="utf-8") as f:
        return next(csv.reader(f), [])


def save_qa(root, qa):
    refresh_decisions(qa)
    write_csv(qa_path(root), QA_COLUMNS, [qa[d] for d in sorted(qa)])


def _decisions(qa):
    return {d: tuple(q.get(k, "") for k in ("issues", "events", "use_day", "why_excluded"))
            for d, q in qa.items()}


def _ticker_days(held, start, end):
    lo = f"{start:%Y%m%d}" if start else "00000000"
    hi = f"{end:%Y%m%d}" if end else "99999999"
    return sorted({ds for (x, ds) in held if x in ANCHORS and lo <= ds <= hi})


def needs_clean(root, raw_paths, ds, qa_row):
    """New day, rules changed, or a raw file for the day arrived/changed after cleaning."""
    if not qa_row or qa_row.get("rules_version") != RULES_VERSION:
        return True
    paths = [clean_path(root, k, ds) for k in ("trades", "excluded_trades", "quotes")]
    if not all(os.path.exists(p) for p in paths):
        return True
    cleaned = min(os.path.getmtime(p) for p in paths)
    return any(os.path.getmtime(p) > cleaned for p in raw_paths)


def run_clean(root=ROOT, start=None, end=None, rebuild=False):
    log = logging.getLogger(LOGGER)
    held = scan_raw(root)
    days = _ticker_days(held, start, end)
    qa = load_qa(root)
    by_day = defaultdict(list)
    for (_, d), path in held.items():
        by_day[d].append(path)
    todo = [ds for ds in days if rebuild or needs_clean(root, by_day[ds], ds, qa.get(ds))]
    if not todo:
        before = _decisions(qa)
        refresh_decisions(qa)                # a changed threshold or DAY_OVERRIDES entry
        changed = sum(1 for d, v in _decisions(qa).items() if before.get(d) != v)
        if changed or _qa_header(root) != QA_COLUMNS:
            save_qa(root, qa)
        log.info(f"CLEAN: {len(days):,} days up to date (rules v{RULES_VERSION})"
                 + (f"; QA notes / day decisions updated for {changed} days" if changed else ""))
        return
    log.info(f"CLEAN: {len(todo):,} of {len(days):,} days to (re)build, rules v{RULES_VERSION}")
    try:
        for n, ds in enumerate(todo, 1):
            trades, quotes, row = clean_day(held, ds)
            write_csv(clean_path(root, "trades", ds), TRADE_COLUMNS, [t for t in trades if t["on_screen"]])
            write_csv(clean_path(root, "excluded_trades", ds), EXCLUDED_COLUMNS,
                      [t for t in trades if not t["on_screen"]])
            write_csv(clean_path(root, "quotes", ds), QUOTE_COLUMNS, quotes)
            qa[ds] = row
            note = " | ".join(x for x in (row["use_day"] == "no" and f"NOT USED: {row['why_excluded']}",
                                          row["issues"] and f"ISSUES: {row['issues']}", row["events"]) if x)
            log.info(f"  {ds}  {row['ticker_trades']:>4} trades -> {row['ticker_onscreen']:>4} on-screen "
                     f"({row['pct_at_quote']}% at bid/ask) | {row['book_msgs']:>5} quotes | "
                     f"16:00 match {row['close_match_pct']}%" + (f" | {note}" if note else ""))
            if n % 100 == 0:
                save_qa(root, qa)            # keep progress on long runs
    except KeyboardInterrupt:
        log.warning("Interrupted - finished days are saved; run again to continue.")
    save_qa(root, qa)
    log.info(f"CLEAN done -> {os.path.join(root, 'clean')}")


def _tag(start, end, days):
    """Output file name part: 'all' when no dates were given (so a full export replaces the
    last one instead of piling up a new set every day), else the first_last day."""
    return "all" if start is None and end is None else f"{days[0]}_{days[-1]}"


# ==============================================================
# EXPORT: merge clean daily files into single CSVs
# ==============================================================

def run_export(root=ROOT, start=None, end=None, all_days=False):
    log = logging.getLogger(LOGGER)
    run_clean(root, start, end)
    days = _ticker_days(scan_raw(root), start, end)
    if not days:
        log.info("EXPORT: no days in that range.")
        return
    tag = _tag(start, end, days)
    if not all_days:
        keep = used_days(root, days)
        left_out = sorted(set(days) - set(keep))
        if left_out:
            log.info(f"EXPORT leaves out {len(left_out)} day(s) with use_day = no: {', '.join(left_out)} "
                     f"(--all-days to include them)")
        days = keep
    if days:
        log.info(f"EXPORT {len(days):,} days, {days[0]} .. {days[-1]}")
    out_dir = os.path.join(root, "export")
    for kind, columns in (("trades", TRADE_COLUMNS), ("excluded_trades", EXCLUDED_COLUMNS),
                          ("quotes", QUOTE_COLUMNS)):
        paths = [clean_path(root, kind, ds) for ds in days]     # missing ones are skipped
        path = os.path.join(out_dir, f"{kind}_{tag}.csv")
        n = merge_csv(paths, columns, path)
        log.info(f"EXPORT {kind:<15} {n:>10,} rows -> {path}")
        if n > EXCEL_MAX_ROWS:
            log.warning(f"  {kind}: {n:,} rows is more than Excel can open ({EXCEL_MAX_ROWS:,}) - "
                        f"Excel would cut it off. Export a shorter date range, or read it in Python.")


EXCEL_MAX_ROWS = 1_048_575          # a sheet holds 1,048,576 rows including the header


READ_THREADS = 16      # daily files read at once: on a network drive each open costs ~0.1-0.5 s
                       # (antivirus scans it), so reading one at a time is what makes export slow


def _read_bytes(path):
    try:
        with open(path, "rb") as f:
            return f.read()
    except FileNotFoundError:
        return None


def merge_csv(paths, columns, out_path):
    """Join daily CSVs into one. Files are read several at a time (READ_THREADS) and written in
    date order; rows are copied as they are, and only a small batch is in memory at once. A
    file whose header differs from `columns` (an older version) is mapped onto them row by row.
    Missing files are skipped."""
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    tmp, header, count = out_path + ".tmp", ",".join(columns), [0]
    batch = READ_THREADS * 4

    def _append(out, data):
        first, _, rest = data.partition(b"\n")
        if first.decode("utf-8-sig").rstrip("\r") == header:
            if rest:
                out.write(rest)
                count[0] += rest.count(b"\n")
                if not rest.endswith(b"\n"):        # no newline at the end of the file
                    out.write(b"\r\n")
                    count[0] += 1
            return
        rows = list(csv.DictReader(io.StringIO(data.decode("utf-8-sig"), newline="")))
        buf = io.StringIO()
        csv.DictWriter(buf, fieldnames=columns, extrasaction="ignore").writerows(rows)
        out.write(buf.getvalue().encode("utf-8"))
        count[0] += len(rows)

    def _write():
        count[0] = 0
        with open(tmp, "wb") as out, ThreadPoolExecutor(READ_THREADS) as pool:
            out.write((header + "\r\n").encode("utf-8"))
            for i in range(0, len(paths), batch):
                for data in pool.map(_read_bytes, paths[i:i + batch]):
                    if data:
                        _append(out, data)
    retry_locked(_write, os.path.basename(tmp))
    retry_locked(lambda: os.replace(tmp, out_path), os.path.basename(out_path))
    return count[0]


# ==============================================================
# CLI
# ==============================================================

def _ymd(s):
    for fmt in ("%Y%m%d", "%Y-%m-%d"):
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            pass
    raise argparse.ArgumentTypeError(f"expected yyyymmdd, got {s!r}")


def parse_args(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if not argv or (argv[0].startswith("-") and argv[0] not in ("-h", "--help")):
        argv = ["clean"] + argv      # no command given -> clean (scheduled runs)
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--root", default=ROOT, help="ticker_history folder (default: %(default)s)")
    common.add_argument("--start", type=_ymd, help="earliest date, yyyymmdd")
    common.add_argument("--end", type=_ymd, help="latest date, yyyymmdd")
    p = argparse.ArgumentParser(description="ASX liquidity rules, clean files and daily QA")
    sub = p.add_subparsers(dest="command", required=True)
    c = sub.add_parser("clean", parents=[common], help="clean files + QA for new or changed days")
    c.add_argument("--rebuild", action="store_true", help="rebuild every day in the range")
    e = sub.add_parser("export", parents=[common], help="merge clean daily files into single CSVs")
    e.add_argument("--all-days", action="store_true", help="include days with use_day = no")
    return p.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    log = setup_logging(args.root, "liquidity.log")
    try:
        if args.command == "export":
            run_export(args.root, args.start, args.end, args.all_days)
        else:
            run_clean(args.root, args.start, args.end, args.rebuild)
    except PermissionError as e:
        log.error(f"Can't write {e.filename}: it's open in another program (Excel?). "
                  f"Close it and run again - everything already saved is kept.")
        return 3
    return 0


if __name__ == "__main__":
    code = main()
    if code:
        sys.exit(code)

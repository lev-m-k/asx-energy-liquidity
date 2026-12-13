"""
ASX Energy - historical intraday data download
==============================================

Downloads the raw data for the liquidity analysis (RBA RDP 2025-07 style) for ASX AU
electricity and stores it exactly as the API sent it. This script only downloads:
the rules for reading the data, the daily QA and the clean files are in asx_liquidity.py,
so changing those never means changing (or re-pasting) the scheduled downloader.

Datasets (one CSV per trading day each, written once, atomically)
    ticker_futures   /api/ticker?futures=au_electricity&date=...  book, trade, settle messages
    tradelog         /api/tradelog?market=au_electricity&date=... every trade with its type:
                     N on screen, B block, Z strip legs, E EFP (the ticker has no such flag)
    eod_futures      /api/data?futures=au_electricity&date=...    bid/ask at the 16:00 close,
                     settle, volume, open interest
    ticker_options   /api/ticker?options=au_electricity&date=...  off by default: ~100 book
    eod_options      /api/data?options=au_electricity&date=...    updates a day, nothing to measure
    reference/ticks_au.csv   /api/ticks?market=au   official contract hours

The ticker is the anchor: ticker history starts later than end-of-day history, so the
other datasets are only fetched for days that have ticker data.

Layout
    ticker_history/
        raw/<dataset>/<yyyy>/<yyyymmdd>.csv
        reference/ticks_au.csv
        manifest.csv            one row per fetch attempt: status, counts, diagnostics
        ticker_download.log

Ticker file columns (chronological)
    seq                 0..n-1 order within the file (the stream order the API sent,
                        reversed to oldest-first; within a second it is NOT reliable
                        event order - see asx_liquidity.py rule R5)
    api_index           position in the API response (the API sends newest first)
    datetime            yyyyMMddHHmmss as sent (Sydney time); date, time = readable copies
    code, type, bid, bid_size, ask, ask_size, price, volume, settle,
    timestamp_settle, implied_volatility     exactly as sent (strings, no rounding)
    extra               JSON of any undocumented field the API sent

Behaviour
  * Re-running resumes; delete a file to re-pull that day.
  * Backfill walks newest -> oldest; once the ticker returns nothing for
    STOP_AFTER_EMPTY trading days in a row, that's the start of coverage.
  * A day is fetched only after its end-of-day finals are out (07:30 next morning).
  * "No data" answers aren't asked again, except for the last RECHECK_RECENT_DAYS days.
  * The API's undocumented 'first'/'last' response fields are checked against the data
    every day; a mismatch (possible partial response) is logged as a warning.
  * A day ASX answered 'no data' for whose messages arrived in a later day's response
    (29 Jan 2026, inside 30 Jan's) gets its own file copied from that response, then its
    tradelog and end of day. Files are never edited; the manifest records the copy.

Usage
    python asx_ticker_history.py                          # download: backfill + daily top-up
    python asx_ticker_history.py download --last-days 3   # quick test: the latest 3 trading days
    python asx_ticker_history.py download --datasets eod_options   # add a dataset later

Requests go through run_all_updates.api_get (shared token, rate limiter, retries).
The limiter is per process: don't run this at the same time as run_all_updates.py.
"""

import argparse
import csv
import gzip
import json
import logging
import os
import re
import sys
import time
from collections import Counter
from datetime import datetime, timedelta
from datetime import time as dtime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))   # the pipeline folder
from asx_config import DATA_DIR  # noqa: E402  paths come from config.json
ASX_DIR = str(DATA_DIR)
from run_all_updates import (  # noqa: E402  shared auth, rate limiter and retries
    BASE_URL, HEADERS, api_get, get_valid_dates,
)

# ==============================================================
# CONFIG
# ==============================================================
ROOT = os.path.join(ASX_DIR, "liquidity", "ticker_history")
MARKET = "au_electricity"

# name: (endpoint, fixed params, kind)
DATASETS = {
    "ticker_futures": ("ticker",   {"futures": MARKET}, "ticker"),
    "ticker_options": ("ticker",   {"options": MARKET}, "ticker"),
    "tradelog":       ("tradelog", {"market": MARKET},  "tradelog"),
    "eod_futures":    ("data",     {"futures": MARKET}, "eod"),
    "eod_options":    ("data",     {"options": MARKET}, "eod"),
}
ANCHORS = ("ticker_futures", "ticker_options")
# ticker_options is off by default: ~100 book updates and a handful of trades a day across
# 7,000+ series (the rest is settlement prices) - nothing to bucket, but 2/3 of the storage.
DEFAULT_DATASETS = ("ticker_futures", "tradelog", "eod_futures")

FINAL_AFTER = dtime(7, 30)    # tradelog / open interest finals: 07:30 the next morning (Sydney)
STOP_AFTER_EMPTY = 15         # consecutive no-ticker trading days = start of coverage (0 = never stop)
RECHECK_RECENT_DAYS = 7       # "no data" answers younger than this are asked again
MAX_CONSECUTIVE_ERRORS = 5    # abort (network down / outage) rather than log an error for every day
REQUEST_TIMEOUT = (15, 300)   # (connect, read) seconds; a full day of book messages is a big response
REQUESTS_PER_MIN = 58         # time estimate only; the real limiter is in run_all_updates
COMPRESS = False              # True -> .csv.gz (pandas reads it directly). Decide after a test run.
REFERENCE_MAX_AGE_DAYS = 30

# Exact row counts that would suggest the API is capping a response
SUSPICIOUS_COUNTS = {1000, 2000, 5000, 10000, 20000, 25000, 50000,
                     100000, 200000, 250000, 500000, 1000000}

NATIVE = {   # documented fields per message, in API order
    "ticker":   ["time", "code", "type", "bid", "bid_size", "ask", "ask_size", "price",
                 "volume", "settle", "timestamp_settle", "implied_volatility"],
    "tradelog": ["date", "time", "code", "trade_type", "volume", "price", "hours", "face_value"],
    "eod":      ["code", "date", "bid_size", "bid", "ask_size", "ask", "first", "high", "low",
                 "settle", "volume", "open_interest", "implied_volatility"],
}
COLUMNS = {
    "ticker":   ["seq", "api_index", "datetime", "date", "time", "code", "type", "bid",
                 "bid_size", "ask", "ask_size", "price", "volume", "settle",
                 "timestamp_settle", "implied_volatility", "extra"],
    "tradelog": ["seq", "api_index", "datetime", "date", "time", "code", "trade_type",
                 "volume", "price", "hours", "face_value", "extra"],
    "eod":      ["code", "put_call", "date", "bid_size", "bid", "ask_size", "ask", "first",
                 "high", "low", "settle", "volume", "open_interest", "implied_volatility",
                 "extra"],
}
KNOWN_TOP_LEVEL = {
    "ticker":   {"futures", "options", "date", "from", "to", "data", "first", "last"},
    "tradelog": {"market", "futures", "options", "date", "summary", "data"},
    "eod":      {"futures", "options", "date", "data"},
}
TICKS_FIELDS = ["year", "code", "quarter", "state", "hours", "hours_peak",
                "morning_hours_peak", "evening_hours_peak"]

MANIFEST_COLUMNS = ["date", "dataset", "status", "rows", "codes", "volume", "first_time",
                    "last_time", "breakdown", "diagnostics", "extra_fields", "note", "fetched_at"]

LOGGER = "asx_ticker"


class FatalAPIError(RuntimeError):
    """Authentication / entitlement failure: every further request would fail too."""


class AbortRun(RuntimeError):
    """Too many consecutive errors."""


# ==============================================================
# SMALL HELPERS
# ==============================================================

def _s(v):
    return "" if v is None else str(v)


def _int(v):
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return 0



def _iso(ymd):
    return f"{ymd[:4]}-{ymd[4:6]}-{ymd[6:8]}" if len(ymd) == 8 and ymd.isdigit() else ymd


def _extra(m, native):
    extra = {k: m[k] for k in m if k not in native}
    return (json.dumps(extra, sort_keys=True) if extra else ""), set(extra)



def chrono_order(keys):
    """Indices in chronological order. The API sends newest first, so reversing puts
    same-second messages in the order they happened; the stable sort then fixes any
    stragglers without disturbing those ties."""
    pairs = list(zip(keys, keys[1:]))
    newest_first = sum(a > b for a, b in pairs) > sum(a < b for a, b in pairs)
    order = list(range(len(keys)))
    if newest_first:
        order.reverse()
    order.sort(key=lambda i: keys[i])
    return order, ("newest-first" if newest_first else "oldest-first")


# ==============================================================
# FILES, MANIFEST, LOGGING
# ==============================================================

def raw_path(root, dataset, d):
    ext = ".csv.gz" if COMPRESS else ".csv"
    return os.path.join(root, "raw", dataset, f"{d:%Y}", f"{d:%Y%m%d}{ext}")


def manifest_path(root):
    return os.path.join(root, "manifest.csv")


_RAW_NAME = re.compile(r"^(\d{8})\.csv(\.gz)?$")


def scan_raw(root):
    """{(dataset, 'yyyymmdd'): path} for every raw day file on disk (files are the source of truth)."""
    held = {}
    for dataset in DATASETS:
        for dirpath, _, files in os.walk(os.path.join(root, "raw", dataset)):
            for fn in files:
                m = _RAW_NAME.match(fn)
                if m:
                    held[(dataset, m.group(1))] = os.path.join(dirpath, fn)
    return held


def open_text(path, mode="r"):
    if path.endswith(".gz"):
        return gzip.open(path, mode + "t", newline="", encoding="utf-8")
    return open(path, mode, newline="", encoding="utf-8")


def read_csv(path):
    with open_text(path) as f:
        return list(csv.DictReader(f))


def retry_locked(action, what, tries=8):
    """Run a file operation, waiting out a lock. On a network drive a file is often locked
    for a moment (antivirus, sync, indexing) or for longer (open in Excel)."""
    delay = 0.5
    for attempt in range(1, tries + 1):
        try:
            return action()
        except PermissionError:
            if attempt == tries:
                raise
            if attempt == 3:
                logging.getLogger(LOGGER).warning(
                    f"{what} is locked by another program (open in Excel?) - waiting for it")
            time.sleep(delay)
            delay = min(delay * 2, 8)   # ~30 s in total before giving up


def write_csv(path, columns, rows):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    opener = (lambda p: gzip.open(p, "wt", newline="", encoding="utf-8")) if path.endswith(".gz") \
        else (lambda p: open(p, "w", newline="", encoding="utf-8"))

    def _write():
        with opener(tmp) as f:
            w = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
            w.writeheader()
            w.writerows(rows)
    retry_locked(_write, os.path.basename(tmp))
    retry_locked(lambda: os.replace(tmp, path), os.path.basename(path))


def load_manifest(root):
    latest = {}
    path = manifest_path(root)
    if os.path.exists(path):
        with open(path, newline="", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                latest[(row["date"], row["dataset"])] = row
    return latest


def append_manifest(root, record):
    """Log one fetch attempt. Never stops the run: the data files are the source of truth,
    so a row that can't be written only costs the audit trail (and a no-data day being
    asked again next run)."""
    path = manifest_path(root)

    def _append():
        new_file = not os.path.exists(path)
        with open(path, "a", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=MANIFEST_COLUMNS, extrasaction="ignore")
            if new_file:
                w.writeheader()
            w.writerow(record)
    try:
        retry_locked(_append, "manifest.csv")
    except OSError as e:
        logging.getLogger(LOGGER).error(
            f"manifest.csv still locked ({e.__class__.__name__}) - row for {record['date']} "
            f"{record['dataset']} not logged; its data file is unaffected. Close manifest.csv.")


def setup_logging(root, filename="ticker_download.log"):
    os.makedirs(root, exist_ok=True)
    log = logging.getLogger(LOGGER)
    for h in list(log.handlers):          # safe to re-run in the same IDE session
        log.removeHandler(h)
        h.close()
    log.setLevel(logging.INFO)
    log.propagate = False
    fmt = logging.Formatter("[%(asctime)s] %(levelname)-7s %(message)s", "%Y-%m-%d %H:%M:%S")
    for h in (logging.StreamHandler(sys.stdout),
              logging.FileHandler(os.path.join(root, filename), encoding="utf-8")):
        h.setFormatter(fmt)
        log.addHandler(h)
    return log


def sydney_now():
    try:
        from zoneinfo import ZoneInfo
        return datetime.now(ZoneInfo("Australia/Sydney")).replace(tzinfo=None)
    except Exception:  # Windows without the tzdata package - machine clock is Sydney anyway
        return datetime.now()


def last_final_date(now):
    """Latest session whose end-of-day finals are out (07:30 the next morning)."""
    d = now.date() - timedelta(days=1)
    return d if now.time() >= FINAL_AFTER else d - timedelta(days=1)


# ==============================================================
# PARSERS: API payload -> (rows, manifest info, error)
# ==============================================================

def parse_ticker(payload, ds):
    data = payload.get("data") or []
    if not isinstance(data, list):
        return None, {}, "unexpected 'data' shape"
    if not data:
        return [], {}, ""
    native = NATIVE["ticker"]
    times = [_s(m.get("time")) for m in data]
    order, api_order = chrono_order(times)
    rows, extras = [], set()
    for seq, i in enumerate(order):
        m, t = data[i], times[i]
        good = len(t) == 14 and t.isdigit()
        row = {"seq": seq, "api_index": i, "datetime": t,
               "date": _iso(t[:8]) if good else "",
               "time": f"{t[8:10]}:{t[10:12]}:{t[12:14]}" if good else ""}
        for f in native[1:]:
            row[f] = _s(m.get(f))
        row["extra"], ex = _extra(m, native)
        extras |= ex
        rows.append(row)

    types = Counter(r["type"] for r in rows)
    book = [r for r in rows if r["type"] == "book"]
    one_sided = sum(1 for r in book if bool(r["bid"]) != bool(r["ask"]))
    empty = sum(1 for r in book if not r["bid"] and not r["ask"])
    ties = sum(n for n in Counter((r["code"], r["datetime"]) for r in rows).values() if n > 1)
    codes = {r["code"] for r in rows}
    prefixes = Counter(c[:1] for c in codes)
    other = len(rows) - types["book"] - types["trade"] - types["settle"]
    info = {
        "rows": len(rows), "codes": len(codes),
        "volume": sum(_int(r["volume"]) for r in rows if r["type"] == "trade"),
        "first_time": rows[0]["time"], "last_time": rows[-1]["time"],
        "breakdown": f"book {types['book']} | trade {types['trade']} | settle {types['settle']}"
                     + (f" | other {other}" if other else ""),
        "diagnostics": (f"one_sided {one_sided} | empty {empty} | tie_rows {ties} | order {api_order} | "
                        f"window {_s(payload.get('from'))}-{_s(payload.get('to'))} | code letters "
                        + " ".join(f"{k}:{v}" for k, v in sorted(prefixes.items()))),
        "extra_fields": ",".join(sorted(extras)),
        "off_date": sum(1 for r in rows if r["datetime"][:8] != ds),
    }
    api_span, span_note = check_first_last(payload, rows)
    if api_span:
        info["diagnostics"] += f" | {api_span}"
    if span_note:
        info["note"] = span_note
    return rows, info, ""


def check_first_last(payload, rows):
    """The ticker response carries undocumented top-level 'first' and 'last' values.
    Whatever they are, check they agree with the data actually returned:
      timestamps (yyyyMMddHHmmss or HHmmss) -> must match the earliest/latest message
      other integers (message ids?)          -> their span should equal the row count
    A mismatch is the sign of a partial (capped or paginated) response."""
    first, last = _s(payload.get("first")), _s(payload.get("last"))
    if not first and not last:
        return "", ""
    shown = f"api first {first[:40]} last {last[:40]}"
    dts = sorted(r["datetime"] for r in rows)
    lo, hi = dts[0], dts[-1]

    def as_stamp(v):
        if len(v) == 14 and v.isdigit():
            try:
                datetime.strptime(v, "%Y%m%d%H%M%S")
                return v, "full"
            except ValueError:
                return None, None
        if len(v) == 6 and v.isdigit() and v[:2] <= "23" and v[2:4] <= "59" and v[4:] <= "59":
            return v, "hms"
        return None, None

    (f_val, f_kind), (l_val, l_kind) = as_stamp(first), as_stamp(last)
    if f_val and l_val and f_kind == l_kind:
        ends = {lo, hi} if f_kind == "full" else {lo[8:], hi[8:]}
        if {f_val, l_val} == ends:
            return shown + " (= first/last message time)", ""
        return shown, (f"API says first {first} / last {last} but the data runs {lo} .. {hi} "
                       f"- possibly a partial response")
    if first.lstrip("-").isdigit() and last.lstrip("-").isdigit():
        span = abs(int(last) - int(first)) + 1
        if span == len(rows):
            return shown + f" (span {span:,} = rows)", ""
        return shown + f" (span {span:,} vs {len(rows):,} rows)", ""
    return shown, ""


def parse_tradelog(payload, ds):
    data = payload.get("data") or []
    if not isinstance(data, list):
        return None, {}, "unexpected 'data' shape"
    native = NATIVE["tradelog"]
    keys = [_s(m.get("date")) + _s(m.get("time")).replace(":", "") for m in data]
    order, _ = chrono_order(keys)
    rows, extras = [], set()
    for seq, i in enumerate(order):
        m = data[i]
        row = {"seq": seq, "api_index": i, "datetime": keys[i],
               "date": _iso(_s(m.get("date"))), "time": _s(m.get("time"))}
        for f in native[2:]:
            row[f] = _s(m.get(f))
        row["extra"], ex = _extra(m, native)
        extras |= ex
        rows.append(row)

    volume = sum(_int(r["volume"]) for r in rows)
    notes = []
    summary = payload.get("summary") or {}
    if isinstance(summary, dict) and summary:
        st, sv = _int(summary.get("trades")), _int(summary.get("volume"))
        if st != len(rows) or sv != volume:
            notes.append(f"summary says {st} trades / {sv} lots but data has {len(rows)} / {volume}")
    types = Counter(r["trade_type"] for r in rows)
    info = {
        "rows": len(rows), "codes": len({r["code"] for r in rows}), "volume": volume,
        "first_time": rows[0]["time"] if rows else "", "last_time": rows[-1]["time"] if rows else "",
        "breakdown": " | ".join(f"{t or '?'} {n}" for t, n in sorted(types.items())),
        "extra_fields": ",".join(sorted(extras)),
        "off_date": sum(1 for r in rows if r["datetime"][:8] != ds),
        "note": "; ".join(notes),
    }
    return rows, info, ""


def parse_eod(payload, ds):
    data = payload.get("data")
    items, notes = [], []
    if isinstance(data, list):
        items = [(m, "") for m in data]
    elif isinstance(data, dict):
        for pc in ("call", "put"):
            items += [(m, pc) for m in data.get(pc) or []]
        if set(data) - {"call", "put"}:
            notes.append(f"unexpected keys in data: {sorted(set(data) - {'call', 'put'})}")
    elif data is not None:
        return None, {}, "unexpected 'data' shape"
    native = NATIVE["eod"]
    rows, extras = [], set()
    for m, pc in sorted(items, key=lambda x: _s(x[0].get("code"))):
        row = {f: _s(m.get(f)) for f in native}
        row["date"] = _iso(row["date"])
        row["put_call"] = pc
        row["extra"], ex = _extra(m, native)
        extras |= ex
        rows.append(row)
    info = {
        "rows": len(rows), "codes": len({r["code"] for r in rows}),
        "volume": sum(_int(r["volume"]) for r in rows),
        "breakdown": f"open_interest {sum(_int(r['open_interest']) for r in rows):,}",
        "extra_fields": ",".join(sorted(extras)),
        "off_date": sum(1 for r in rows if r["date"].replace("-", "") != ds),
        "note": "; ".join(notes),
    }
    return rows, info, ""


PARSERS = {"ticker": parse_ticker, "tradelog": parse_tradelog, "eod": parse_eod}


# ==============================================================
# FETCH ONE DATASET-DAY
# ==============================================================

def _error_text(r, n=200):
    try:
        body = r.json()
        if isinstance(body, dict) and "error" in body:
            return str(body["error"])[:n]
    except ValueError:
        pass
    return r.text[:n]


def fetch(dataset, d):
    """One API call. Returns (status, rows, info, note); status ok | no_data | rejected | error."""
    endpoint, params, kind = DATASETS[dataset]
    ds = f"{d:%Y%m%d}"
    try:
        r = api_get(f"{BASE_URL}/{endpoint}", headers=HEADERS,
                    params={**params, "date": ds}, timeout=REQUEST_TIMEOUT)
    except Exception as e:  # network failure that survived api_request's own retries
        return "error", None, {}, f"{type(e).__name__}: {e}"

    if r.status_code in (401, 403):
        raise FatalAPIError(f"HTTP {r.status_code} on {dataset} {ds}: {_error_text(r)}")
    if r.status_code == 404:
        return "no_data", None, {}, _error_text(r)
    if r.status_code == 400:
        return "rejected", None, {}, _error_text(r)
    if r.status_code != 200:
        return "error", None, {}, f"HTTP {r.status_code}: {_error_text(r)}"
    try:
        payload = r.json()
    except ValueError:
        return "error", None, {}, "response was not valid JSON"
    if not isinstance(payload, dict):
        return "error", None, {}, "unexpected response shape"

    echoed = _s(payload.get("date"))
    if echoed and echoed != ds:   # guards against the date parameter being ignored
        return "error", None, {}, f"asked for {ds} but the API answered for {echoed}"

    rows, info, err = PARSERS[kind](payload, ds)
    if err:
        return "error", None, {}, err
    unknown = sorted(set(payload) - KNOWN_TOP_LEVEL[kind])
    if unknown:   # e.g. a pagination / truncation marker would show up here
        info["unknown_keys"] = ", ".join(f"{k}={_s(payload[k])[:60]}" for k in unknown)
    if not rows and dataset in ANCHORS:
        return "no_data", None, info, "HTTP 200 with no messages"
    return "ok", rows, info, ""


_warned_extra = set()


def fetch_and_store(root, dataset, d, held, log):
    ds = f"{d:%Y%m%d}"
    kind = DATASETS[dataset][2]
    status, rows, info, note = fetch(dataset, d)
    rec = {"date": ds, "dataset": dataset, "status": status,
           "fetched_at": datetime.now().isoformat(timespec="seconds"), **info}
    notes = [x for x in (note, info.get("note")) if x]
    quiet = []    # recorded in the manifest, not repeated on screen every day

    if status == "ok":
        if rows and info.get("off_date") == len(rows):
            status = rec["status"] = "error"
            notes.append(f"no rows dated {ds}")
        else:
            if info.get("off_date"):
                notes.append(f"{info['off_date']} rows not dated {ds}")
            if len(rows) in SUSPICIOUS_COUNTS:
                notes.append(f"exactly {len(rows):,} rows - check the API isn't capping responses")
            new_extra = (dataset, info.get("extra_fields"))
            if new_extra[1] and new_extra not in _warned_extra:   # once per run; manifest has every day
                _warned_extra.add(new_extra)
                log.warning(f"{dataset}: API sends undocumented fields {new_extra[1]} - kept in the "
                            f"'extra' column (look at them: a trade flag or sequence id would be useful)")
            if info.get("unknown_keys"):
                quiet.append(f"unexpected response keys: {info['unknown_keys']}")
                key_names = (dataset, "top", tuple(k.split("=")[0] for k in info["unknown_keys"].split(", ")))
                if key_names not in _warned_extra:
                    _warned_extra.add(key_names)
                    log.warning(f"{dataset}: unexpected response keys {info['unknown_keys']} "
                                f"(values recorded in manifest.csv every day)")
            path = raw_path(root, dataset, d)
            try:
                write_csv(path, COLUMNS[kind], rows)
                held[(dataset, ds)] = path
            except OSError as e:
                status = rec["status"] = "error"
                notes.append(f"write failed: {e}")
    rec["note"] = "; ".join(notes + quiet)
    append_manifest(root, rec)

    label = f"{ds} {dataset:<14}"
    if status == "ok":
        span = f" | {rec['first_time']}-{rec['last_time']}" if rec.get("first_time") else ""
        log.info(f"{label} {rec['rows']:>8,} rows | {rec.get('codes', 0)} codes | "
                 f"{rec.get('breakdown', '')}{span}")
        if notes:
            log.warning(f"{label} {'; '.join(notes)}")
    elif status == "error":
        log.error(f"{label} {rec['note']}")
    else:
        log.info(f"{label} {status}: {rec['note']}")
    return status


RECOVER_WITHIN_DAYS = 7       # look for a no-data day's messages in files up to this many days later


def recover_other_days(root, held, log):
    """ASX sometimes sends a day's ticker messages in the next day's response: on 30 Jan 2026
    the response also held all of 29 Jan, while asking for 29 Jan gave 'data not found'.
    The response file stays exactly as sent; the messages are also copied into their own
    day's file - but only for a trading day ASX answered 'no data' for, so a day with data of
    its own is never touched (some days carry a stray copy of the previous day's settlement
    prices). The manifest says where the copy came from, and the cleaning then checks the
    day against its own tradelog like any other. Returns the days recovered."""
    manifest = load_manifest(root)
    first_held = min((ds for (x, ds) in held if x in ANCHORS), default="99999999")
    wanted = {(x, d) for (d, x), r in manifest.items()
              if x in ANCHORS and r.get("status") == "no_data" and (x, d) not in held and d > first_held}
    recovered = set()
    for (ds, dataset), rec in sorted(manifest.items()):
        if (dataset not in ANCHORS or rec.get("status") != "ok" or (dataset, ds) not in held
                or "rows not dated" not in (rec.get("note") or "")):
            continue
        file_day = datetime.strptime(ds, "%Y%m%d").date()
        targets = {d for (x, d) in wanted if x == dataset and
                   0 < (file_day - datetime.strptime(d, "%Y%m%d").date()).days <= RECOVER_WITHIN_DAYS}
        if not targets:
            continue
        by_day = {}
        for r in read_csv(held[(dataset, ds)]):
            if r["datetime"][:8] in targets:
                by_day.setdefault(r["datetime"][:8], []).append(r)
        for d, part in sorted(by_day.items()):
            day = datetime.strptime(d, "%Y%m%d").date()
            path = raw_path(root, dataset, day)
            write_csv(path, COLUMNS[DATASETS[dataset][2]], part)
            held[(dataset, d)] = path
            wanted.discard((dataset, d))
            types = Counter(r["type"] for r in part)
            append_manifest(root, {
                "date": d, "dataset": dataset, "status": "ok", "rows": len(part),
                "codes": len({r["code"] for r in part}), "first_time": part[0]["time"],
                "last_time": part[-1]["time"],
                "breakdown": f"book {types['book']} | trade {types['trade']} | settle {types['settle']}",
                "note": f"recovered: {len(part):,} messages dated {d} that ASX sent in the {ds} response",
                "fetched_at": datetime.now().isoformat(timespec="seconds")})
            log.warning(f"{d} {dataset:<14} recovered {len(part):,} messages dated {d} from the {ds} "
                        f"response ({part[0]['time']}-{part[-1]['time']}; ASX had answered 'no data')")
            recovered.add(day)
    return sorted(recovered)


# ==============================================================
# REFERENCE DATA
# ==============================================================

def refresh_reference(root, log, force=False):
    """Official contract hours per code/period (for MWh-weighting turnover, depth, flow)."""
    path = os.path.join(root, "reference", "ticks_au.csv")
    if (not force and os.path.exists(path)
            and time.time() - os.path.getmtime(path) < REFERENCE_MAX_AGE_DAYS * 86400):
        return
    try:
        r = api_get(f"{BASE_URL}/ticks", headers=HEADERS, params={"market": "au"},
                    timeout=REQUEST_TIMEOUT)
        ticks = r.json().get("ticks") if r.status_code == 200 else None
    except Exception as e:
        log.warning(f"Reference ticks not refreshed: {type(e).__name__}: {e}")
        return
    if not ticks:
        log.warning(f"Reference ticks not refreshed (HTTP {r.status_code})")
        return
    rows = []
    for m in ticks:
        row = {f: _s(m.get(f)) for f in TICKS_FIELDS}
        row["extra"], _ = _extra(m, TICKS_FIELDS)
        rows.append(row)
    write_csv(path, TICKS_FIELDS + ["extra"], rows)
    log.info(f"Reference: {len(rows):,} contract-hours rows -> {path}")


# ==============================================================
# DOWNLOAD
# ==============================================================

def run_download(root=ROOT, start=None, end=None, datasets=DEFAULT_DATASETS, max_days=None,
                 stop_after=STOP_AFTER_EMPTY, retry_no_data=False, refresh_ref=False, last_days=None):
    log = logging.getLogger(LOGGER)
    datasets = [x for x in DATASETS if x in datasets]
    anchors = [x for x in datasets if x in ANCHORS]
    extras = [x for x in datasets if x not in ANCHORS]
    now = sydney_now()
    today = now.date()
    last = last_final_date(now)
    end = min(end, last) if end else last

    dates = sorted((d for d in get_valid_dates()
                    if d <= end and (start is None or d >= start)), reverse=True)
    if last_days:                       # only the N most recent trading days (fills any gaps)
        dates = dates[:last_days]
    if not dates:
        log.info("No trading dates in the requested range.")
        return
    refresh_reference(root, log, force=refresh_ref)

    held = scan_raw(root)
    manifest = load_manifest(root)

    def known_empty(dataset, ds, d):
        prev = manifest.get((ds, dataset))
        return (prev is not None and prev["status"] in ("no_data", "rejected")
                and not retry_no_data and (today - d).days > RECHECK_RECENT_DAYS)

    def has_ticker(ds):
        return any((a, ds) in held for a in ANCHORS)

    todo = 0
    for d in dates:
        ds = f"{d:%Y%m%d}"
        for x in datasets:
            if (x, ds) not in held and not known_empty(x, ds, d) and (x in ANCHORS or anchors or has_ticker(ds)):
                todo += 1
    log.info(f"DOWNLOAD {', '.join(datasets)}: trading dates {dates[-1]} .. {dates[0]}")
    if todo:
        log.info(f"  up to {todo:,} requests, ~{todo / REQUESTS_PER_MIN:.0f}+ min at the rate limit "
                 f"(fewer once the start of ticker coverage is found)")

    active = list(anchors)
    empty_streak = Counter()
    err_streak = 0
    stats = Counter()
    days_requested = 0
    t0 = time.monotonic()

    def after(status, is_anchor, dataset, ds):
        nonlocal err_streak
        stats[f"{dataset} {status}"] += 1
        if status == "ok":
            err_streak = 0
            if is_anchor:
                empty_streak[dataset] = 0
        elif status in ("no_data", "rejected", "known empty"):
            if status != "known empty":
                err_streak = 0
            if is_anchor:
                empty_streak[dataset] += 1
                if stop_after and empty_streak[dataset] >= stop_after:
                    active.remove(dataset)
                    log.info(f"{dataset}: no data for {stop_after} trading days in a row back to "
                             f"{ds} - treating that as the start of coverage.")
        else:
            err_streak += 1
            if err_streak >= MAX_CONSECUTIVE_ERRORS:
                raise AbortRun(f"{err_streak} errors in a row - stopping. Fix the cause and "
                               f"re-run; failed days will be retried.")

    try:
        for d in dates:
            if anchors and not active:
                break
            if max_days is not None and days_requested >= max_days:
                log.info(f"Stopping after --max-days {max_days}.")
                break
            ds = f"{d:%Y%m%d}"
            requested = False
            for a in list(active):
                if (a, ds) in held:
                    empty_streak[a] = 0
                    continue
                if known_empty(a, ds, d):
                    status = "known empty"
                else:
                    requested = True
                    status = fetch_and_store(root, a, d, held, log)
                after(status, True, a, ds)
            for x in extras if has_ticker(ds) else ():
                if (x, ds) in held:
                    continue
                if known_empty(x, ds, d):
                    status = "known empty"
                else:
                    requested = True
                    status = fetch_and_store(root, x, d, held, log)
                after(status, False, x, ds)
            if requested:
                days_requested += 1
        for d in recover_other_days(root, held, log):    # then their tradelog and end of day
            for x in extras:
                if (x, f"{d:%Y%m%d}") not in held:
                    after(fetch_and_store(root, x, d, held, log), False, x, f"{d:%Y%m%d}")
    except KeyboardInterrupt:
        log.warning("Interrupted. Every file written so far is complete - re-run to resume.")
    except AbortRun as e:
        log.error(str(e))

    took = (time.monotonic() - t0) / 60
    log.info(f"DOWNLOAD DONE in {took:.1f} min")
    for k, v in sorted(stats.items()):
        log.info(f"  {k:<28} {v:,}")
    log_coverage(root, log)


def log_coverage(root, log):
    held = scan_raw(root)
    valid = [f"{d:%Y%m%d}" for d in get_valid_dates()]
    ticker_days = sorted({ds for (x, ds) in held if x in ANCHORS})
    for dataset in DATASETS:
        have = sorted(ds for (x, ds) in held if x == dataset)
        if not have:
            continue
        if dataset in ANCHORS:
            span = [v for v in valid if have[0] <= v <= have[-1]]
        else:
            span = ticker_days      # supplementary data is only wanted on ticker days
        missing = [v for v in span if (dataset, v) not in held]
        msg = (f"  {dataset:<14} {len(have):,} days, {have[0]} .. {have[-1]}; "
               f"{len(missing)} missing")
        if missing:
            msg += f" (e.g. {', '.join(missing[:5])} - see manifest.csv)"
        log.info(msg)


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
        argv = ["download"] + argv   # no command given -> download (Task Scheduler / IDE runs)

    p = argparse.ArgumentParser(description="ASX Energy historical intraday data download")
    sub = p.add_subparsers(dest="command", required=True)
    d = sub.add_parser("download", help="backfill / top up raw day files")
    d.add_argument("--root", default=ROOT, help="output folder (default: %(default)s)")
    d.add_argument("--start", type=_ymd, help="earliest date, yyyymmdd")
    d.add_argument("--end", type=_ymd, help="latest date, yyyymmdd")
    d.add_argument("--datasets", nargs="+", choices=list(DATASETS), default=list(DEFAULT_DATASETS))
    d.add_argument("--last-days", type=int,
                   help="only the N most recent trading days, filling in any missing (e.g. a test)")
    d.add_argument("--max-days", type=int, help="stop after requesting this many dates (testing)")
    d.add_argument("--stop-after", type=int, default=STOP_AFTER_EMPTY,
                   help="consecutive no-ticker days that mark the start of coverage; 0 = never stop")
    d.add_argument("--retry-no-data", action="store_true",
                   help="ask again for dates that previously returned no data")
    d.add_argument("--refresh-reference", action="store_true", help="re-download contract hours now")
    return p.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    log = setup_logging(args.root)
    try:
        run_download(args.root, args.start, args.end, args.datasets, args.max_days,
                     args.stop_after, args.retry_no_data, args.refresh_reference, args.last_days)
    except FatalAPIError as e:
        log.error(f"{e} - check the API token and market entitlement. Nothing further requested.")
        return 2
    except PermissionError as e:
        log.error(f"Can't write {e.filename}: it's open in another program (Excel?). "
                  f"Close it and run again - everything already saved is kept.")
        return 3
    return 0


if __name__ == "__main__":
    code = main()
    if code:
        sys.exit(code)

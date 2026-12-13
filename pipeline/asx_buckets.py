"""
ASX Energy - liquidity tables (5-minute buckets and friends), built incrementally
=================================================================================

Turns the clean daily files from asx_liquidity.py into a few plain tables, one CSV per month,
ready for the order-book liquidity measures (tightness, immediacy, depth, resiliency). Only
months with a new or re-cleaned day are rebuilt, so the daily update takes seconds.

    python asx_buckets.py              clean any new days, then rebuild the months that changed
    python asx_buckets.py --rebuild    rebuild every month (not normally needed)

OUTPUT  ticker_history\\tables\\
    buckets\\yyyy-mm.csv    one row per contract, day and 5-minute interval from 10:00 to 16:00
                           (72 a day): the RBA paper's 5-minute variables, with the spread and
                           depth time-weighted because quotes here change rarely
    daily\\yyyy-mm.csv      one row per contract and day (10:00-16:00): quoted spread, presence,
                           depth, turnover, the 16:00 book, and ASX's settlement price, volume
                           and open interest from the end-of-day file
    trades\\yyyy-mm.csv     one row per on-screen trade: its direction, the book before it, and
                           the midpoint 5, 15, 30 and 60 minutes later and at 16:00
    offscreen\\yyyy-mm.csv  one row per block or EFP in the tradelog, with the screen book when
                           it was registered
    contracts.csv          one row per contract: group, state, period, MWh per lot
    notes.csv              every column, and which framework measure it feeds
    built.csv              the months built and from which days: how the update knows what changed
  Days with use_day = no in daily_qa are left out. Each month is a plain CSV that opens in Excel
  (~170,000 rows for the buckets); R and Power BI can read the whole folder at once.

THE RBA PAPER'S 5-MINUTE VARIABLES (RDP 2025-07, section 3)
    Bucket membership   A quote or trade is in a bucket if it is after the bucket's start and at
                        or before its end; the first bucket also takes 10:00:00 (paper, fn 5). So
                        10:05:00 is in the 10:00 bucket and 16:00:00 in the 15:55 bucket.
    Last price          mid: the midpoint of the book at the end of the bucket. The change in price
                        is mid minus the previous bucket's mid.
    Bid-ask spread      spread_timewtd: the spread of the two-sided book standing at each second,
                        averaged over the bucket's two-sided seconds.
    Best depth          bid_depth_timewtd, ask_depth_timewtd: lots (= MW) at the best bid and ask,
                        averaged the same way. depth_timewtd is their average (best depth; the
                        paper uses its log) and bid minus ask is the order imbalance.
    Turnover            lots / mwh in total; buy_mwh / sell_mwh buyer- and seller-initiated:
                        trades at the bid or ask (the paper's rule) and trades whose price shows
                        the side (a quote posted in the same second, or beyond the best price).
    Price impact        estimated, not tabulated: the paper regresses 30-second price changes on
                        net buyer-initiated volume over a trailing 90 minutes. The trades table
                        and the clean quotes hold everything it needs.
    The paper averages the spread and depth over the quotes that arrive in the bucket. Here most
    buckets get no new quote (quotes change about a third as often as the 5-minute clock), so
    that average would usually be blank, and when it isn't, a burst of re-pricing outweighs the
    quote that then stands for minutes. Weighting by seconds gives a value whenever a two-sided
    book stood. One-sided and empty seconds are left out of the spread and depth and counted in
    two_sided_s / one_sided_s instead. quotes_two_sided counts the paper's observations.

THE BOOK (same rules as asx_liquidity.py)
    Each book message is the full best bid and ask (R1) and stands until the contract's next
    message that day; with several in one second the last one stands (R5). Messages before 10:00
    set the opening book. Before a contract's first message of the day there is no book.
    Two-sided means quote_type "Two-sided". The 16:00 book includes messages at 16:00:00, as in
    the 16:00 check against ASX's end-of-day file.

TRADE DIRECTION (sign_tier in the trades table)
    quote     at the bid or ask before the trade: the paper's rule (~87% of trades)
    visible   at a quote posted in the trade's own second, or beyond the best price (~10%)
    inferred  inside the spread (midpoint rule) or by price change (tick rule): a guess (~3%)
    none      unsigned
  buy_* / sell_* count quote + visible. For the paper's rule alone, use sign_tier = quote.

Known gap (asx_liquidity.py): from Oct 2026 a batch of SA cap orders (GS 2027-29) posted around
11:30 each day is never shown withdrawn, so those books can show phantom orders afterwards.
"""

import argparse
import hashlib
import logging
import os
import re
import sys
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from asx_ticker_history import ROOT, LOGGER, setup_logging, scan_raw  # noqa: E402  same folder
import asx_liquidity as liq  # noqa: E402  clean files, daily QA, contract codes
from asx_describe import add_groups, add_tenor, tenor_label  # noqa: E402  same groups and tenor as describe

# ==============================================================
# CONFIG
# ==============================================================

VERSION = "4"                      # change to make every month rebuild once
SESSION_START = 10 * 3600          # 10:00
SESSION_END = 16 * 3600            # 16:00
INTERVAL = 300                     # 5 minutes
N_BUCKETS = (SESSION_END - SESSION_START) // INTERVAL          # 72
HORIZONS = (5, 15, 30, 60)         # minutes after a trade at which the midpoint is read again
DAY = 86400
READ_THREADS = 16                  # files read at once (a network drive is slow per file, not per byte)
DECIMALS = 8
SIGN_TIER = {"quote": "quote", "same-second quote": "visible", "outside quote": "visible",
             "midpoint": "inferred", "tick": "inferred"}
OFFSCREEN_TYPES = {"B": "block", "X": "block", "E": "EFP"}
BOOK_STATE = np.array(["none", "two-sided", "bid only", "ask only"], dtype=object)
_FUTURE = re.compile(r"^[A-Z]{3}\d{4}$")
STARTS = np.array([f"{(SESSION_START + b * INTERVAL) // 3600:02d}:{(SESSION_START + b * INTERVAL) % 3600 // 60:02d}"
                   for b in range(N_BUCKETS)], dtype=object)
TABLES = ("buckets", "daily", "trades", "offscreen")
TIMEWTD = ("spread", "spread_pct", "depth", "bid_depth", "ask_depth")   # averaged over two-sided seconds

Q_COLS = ["date", "time", "seq", "code", "load", "state", "period", "year", "bid", "bid_size", "ask",
          "ask_size", "quote_type", "spread", "midpoint", "depth"]
T_COLS = ["date", "time", "seq", "code", "load", "state", "period", "year", "price", "volume", "hours", "mwh",
          "direction", "sign_method", "bid_before", "ask_before"]
STR_COLS = {"date", "time", "code", "load", "state", "period", "quote_type", "direction", "sign_method",
            "trade_type"}


# ==============================================================
# WHICH MONTHS TO BUILD
# ==============================================================

def _ds_date(ds):
    return f"{ds[:4]}-{ds[4:6]}-{ds[6:]}"


def month_days(root):
    """{'yyyy-mm': [yyyymmdd, ...]}: cleaned days that daily_qa keeps (use_day = yes)."""
    out = defaultdict(list)
    for ds, row in sorted(liq.load_qa(root).items()):
        if row.get("use_day", "yes") != "no" and os.path.exists(liq.clean_path(root, "quotes", ds)):
            out[f"{ds[:4]}-{ds[4:6]}"].append(ds)
    return dict(out)


def day_inputs(root, held, ds):
    return {"quotes": liq.clean_path(root, "quotes", ds), "trades": liq.clean_path(root, "trades", ds),
            "eod": held.get(("eod_futures", ds)), "tradelog": held.get(("tradelog", ds))}


def _stamp(path):
    try:
        st = os.stat(path)
        return f"{st.st_mtime_ns}:{st.st_size}"
    except (OSError, TypeError):
        return "-"


def signatures(root, held, months):
    """A fingerprint per month of its days and their input files (time and size): it changes
    when a day is added, dropped, re-cleaned or re-downloaded, or when VERSION changes."""
    items = [(m, ds, k, p) for m, days in months.items() for ds in days
             for k, p in day_inputs(root, held, ds).items()]
    with ThreadPoolExecutor(READ_THREADS) as pool:
        stamps = list(pool.map(lambda it: _stamp(it[3]), items))
    h = {m: hashlib.sha1(VERSION.encode()) for m in months}
    for (m, ds, k, _), s in zip(items, stamps):
        h[m].update(f"{ds}|{k}|{s};".encode())
    return {m: x.hexdigest()[:16] for m, x in h.items()}


def load_built(out_dir):
    path = os.path.join(out_dir, "built.csv")
    if not os.path.exists(path):
        return {}
    return {r["month"]: r for r in pd.read_csv(path, dtype=str).to_dict("records")}


# ==============================================================
# READING ONE MONTH
# ==============================================================

def _read(path, cols):
    if not path or not os.path.exists(path):
        return None
    return pd.read_csv(path, dtype={c: str for c in STR_COLS}, keep_default_na=False, na_values=[""],
                       usecols=lambda c: c in cols)


def _sod(times):
    t = times.fillna("00:00:00").astype(str)
    return (t.str[0:2].astype(int) * 3600 + t.str[3:5].astype(int) * 60 + t.str[6:8].astype(int)).to_numpy(np.int64)


def read_month(root, held, days):
    """The month's clean quotes and trades, end-of-day rows and off-screen tradelog rows."""
    jobs = []
    for ds in days:
        p = day_inputs(root, held, ds)
        jobs += [("quotes", ds, p["quotes"], Q_COLS), ("trades", ds, p["trades"], T_COLS),
                 ("eod", ds, p["eod"], ["code", "settle", "volume", "open_interest"]),
                 ("tradelog", ds, p["tradelog"], ["time", "code", "trade_type", "volume", "price", "hours"])]
    with ThreadPoolExecutor(READ_THREADS) as pool:
        frames = list(pool.map(lambda j: _read(j[2], j[3]), jobs))
    parts = defaultdict(list)
    for (kind, ds, _, _), df in zip(jobs, frames):
        if df is not None and len(df):
            parts[kind].append(df if kind in ("quotes", "trades") else df.assign(date=_ds_date(ds)))
    out = {}
    for kind, cols in (("quotes", Q_COLS), ("trades", T_COLS), ("eod", ["code", "date"]),
                       ("tradelog", ["code", "date"])):
        df = pd.concat(parts[kind], ignore_index=True) if parts[kind] else pd.DataFrame(columns=cols)
        for c in df.columns:
            if c not in STR_COLS and c not in ("code", "date"):
                df[c] = pd.to_numeric(df[c], errors="coerce")
        out[kind] = df
    for kind in ("quotes", "trades", "tradelog"):
        if len(out[kind]):
            out[kind]["sod"] = _sod(out[kind]["time"])
        else:
            out[kind]["sod"] = pd.Series(dtype=np.int64)
    return out


# ==============================================================
# CONTRACT-DAYS AND THE BOOK
# ==============================================================

def contract_days(q, t):
    """One row per contract and day with a book message or an on-screen trade."""
    cd = pd.concat([q[["code", "date"]], t[["code", "date"]]]).drop_duplicates()
    info = pd.concat([t[["code", "load", "state", "period", "year"]],
                      q[["code", "load", "state", "period", "year"]]]).drop_duplicates("code")
    cd = add_tenor(add_groups(cd.merge(info, on="code", how="left")))
    cd["tenor"] = [tenor_label(k, n) for k, n in zip(cd["kind"], cd["ahead"])]
    hours = t.dropna(subset=["hours"]).drop_duplicates("code").set_index("code")["hours"]
    cd["hours"] = cd["code"].map(hours)
    for code in cd.loc[cd["hours"].isna(), "code"].unique():
        h = pd.to_numeric(liq.contract_hours(code), errors="coerce")
        cd.loc[cd["code"] == code, "hours"] = h
    cd = cd.sort_values(["date", "code"]).reset_index(drop=True)
    cd["cd"] = np.arange(len(cd))
    return cd


def book_states(qm):
    """Messages in time order, and the book at the end of each second that had one (S)."""
    qm = qm.sort_values(["cd", "sod", "seq"], kind="mergesort").reset_index(drop=True)
    s = qm[~qm.duplicated(["cd", "sod"], keep="last")]
    qt = s["quote_type"].fillna("")
    two = (qt == "Two-sided").to_numpy()
    mid = np.where(two, s["midpoint"].to_numpy(float), np.nan)
    spread = np.where(two, s["spread"].to_numpy(float), np.nan)
    with np.errstate(divide="ignore", invalid="ignore"):
        S = {"cd": s["cd"].to_numpy(np.int64), "sod": s["sod"].to_numpy(np.int64),
             "cat": np.select([two, (qt == "Bid only").to_numpy(), (qt == "Ask only").to_numpy()], [1, 2, 3], 0),
             "two": two, "bid": s["bid"].to_numpy(float), "ask": s["ask"].to_numpy(float), "mid": mid,
             "spread": spread, "spread_pct": np.where(mid > 0, 100 * spread / mid, np.nan),
             "depth": np.where(two, s["depth"].to_numpy(float), np.nan),
             "bid_depth": np.where(two, s["bid_size"].to_numpy(float), np.nan),
             "ask_depth": np.where(two, s["ask_size"].to_numpy(float), np.nan)}
    S["key"] = S["cd"] * DAY + S["sod"]
    k2 = np.flatnonzero(two)
    S2 = {k: S[k][k2] for k in ("key", "cd", "sod", "mid")}
    return qm, S, S2


def state_at(S, S2, cd, sod, after=None):
    """The book at the end of second `sod` per (cd, sod): index into S (-1 = no book yet) and the
    latest two-sided midpoint at or before then - posted at or after `after` if given (so a
    trade is never measured against the book before it)."""
    n = len(cd)
    if not len(S["key"]):
        return np.full(n, -1), np.full(n, np.nan)
    key = cd * DAY + sod
    k = np.searchsorted(S["key"], key, side="right") - 1
    k = np.where((k >= 0) & (S["cd"][np.maximum(k, 0)] == cd), k, -1)
    kk = np.maximum(k, 0)
    mid = np.where((k >= 0) & S["two"][kk], S["mid"][kk], np.nan)
    if not len(S2["key"]):
        return k, mid
    j = np.searchsorted(S2["key"], key, side="right") - 1
    jj = np.maximum(j, 0)
    ok = (j >= 0) & (S2["cd"][jj] == cd)
    if after is not None:
        ok &= S2["sod"][jj] >= after
    return k, np.where(np.isnan(mid), np.where(ok, S2["mid"][jj], np.nan), mid)


def obs_bucket(sod):
    """RBA membership: after the bucket's start and at or before its end; 10:00:00 is in the
    first. -1 outside 10:00:00-16:00:00."""
    b = np.maximum(sod - SESSION_START - 1, 0) // INTERVAL
    return np.where((sod >= SESSION_START) & (sod <= SESSION_END), b, -1)


def time_pieces(S):
    """Each state's time in 10:00-16:00 split at bucket boundaries: (state, bucket, seconds)."""
    cd, sod = S["cd"], S["sod"]
    same = np.r_[cd[1:] == cd[:-1], False]
    end = np.minimum(np.where(same, np.r_[sod[1:], 0], SESSION_END), SESSION_END)
    start = np.maximum(sod, SESSION_START)
    idx = np.flatnonzero(end > start)
    start, end = start[idx], end[idx]
    b0, b1 = (start - SESSION_START) // INTERVAL, (end - 1 - SESSION_START) // INTERVAL
    n = b1 - b0 + 1
    b = np.repeat(b0, n) + (np.arange(n.sum()) - np.repeat(np.cumsum(n) - n, n))
    ps = np.maximum(np.repeat(start, n), SESSION_START + b * INTERVAL)
    pe = np.minimum(np.repeat(end, n), SESSION_START + (b + 1) * INTERVAL)
    return np.repeat(idx, n), b, pe - ps


def _bc(key, w, n):
    return np.bincount(key, weights=w, minlength=n)[:n]


def _div(a, b):
    with np.errstate(divide="ignore", invalid="ignore"):
        return np.where(b > 0, a / b, np.nan)


# ==============================================================
# THE TABLES
# ==============================================================

def prepare_trades(tm):
    d = tm["direction"].fillna("")
    q = np.select([d == "buy", d == "sell"], [1, -1], 0)
    tier = tm["sign_method"].fillna("").map(SIGN_TIER).fillna("none").where(q != 0, "none")
    bb, ab = tm["bid_before"].to_numpy(float), tm["ask_before"].to_numpy(float)
    m0 = np.where(np.isfinite(bb) & np.isfinite(ab) & (ab >= bb), (bb + ab) / 2, np.nan)
    return tm.assign(q=q, sign_tier=tier.to_numpy(), mid_before=m0, bucket=obs_bucket(tm["sod"].to_numpy()))


def bucket_sums(n_cd, S, S2, qm, tm):
    """Per-bucket sums (row = cd * 72 + bucket). Averages are taken from these by one division."""
    G = n_cd * N_BUCKETS
    out = {}
    rows, b, secs = time_pieces(S)                                     # time-weighted
    key = S["cd"][rows] * N_BUCKETS + b
    cat = S["cat"][rows]
    two = cat == 1
    out["two_sided_s"] = _bc(key, secs * two, G)
    out["one_sided_s"] = _bc(key, secs * ((cat == 2) | (cat == 3)), G)
    for c in TIMEWTD:
        out[f"{c}_xs"] = _bc(key, secs * two * np.nan_to_num(S[c][rows]), G)

    ob = obs_bucket(qm["sod"].to_numpy())                              # quote messages (RBA rule)
    m = ob >= 0
    mk = qm["cd"].to_numpy()[m] * N_BUCKETS + ob[m]
    out["quotes"] = _bc(mk, None, G)
    out["quotes_two_sided"] = _bc(mk, (qm["quote_type"].to_numpy()[m] == "Two-sided").astype(float), G)

    gcd = np.repeat(np.arange(n_cd), N_BUCKETS)                       # book at the end of each bucket
    gb = np.tile(np.arange(N_BUCKETS), n_cd)
    k, mid = state_at(S, S2, gcd, SESSION_START + (gb + 1) * INTERVAL)
    kk = np.maximum(k, 0)
    out["mid"] = mid
    out["book_end"] = np.where(k >= 0, S["cat"][kk], 0)
    out["bid_end"] = np.where(k >= 0, S["bid"][kk], np.nan)
    out["ask_end"] = np.where(k >= 0, S["ask"][kk], np.nan)

    tt = tm[tm["bucket"] >= 0]                                         # trades
    tk = tt["cd"].to_numpy() * N_BUCKETS + tt["bucket"].to_numpy()
    lots, mwh = tt["volume"].to_numpy(float), np.nan_to_num(tt["mwh"].to_numpy(float))
    q, tier, px = tt["q"].to_numpy(), tt["sign_tier"].to_numpy(), tt["price"].to_numpy(float)
    main = (tier == "quote") | (tier == "visible")
    out["trades"] = _bc(tk, None, G)
    out["lots"] = _bc(tk, lots, G)
    out["mwh"] = _bc(tk, mwh, G)
    out["buy_mwh"] = _bc(tk, mwh * ((q == 1) & main), G)
    out["sell_mwh"] = _bc(tk, mwh * ((q == -1) & main), G)
    out["px_x_mwh"] = _bc(tk, px * mwh, G)
    return out


BUCKET_COLS = ["date", "bucket_start", "code", "two_sided_s", "one_sided_s",
               "spread_timewtd", "spread_pct_timewtd", "depth_timewtd", "bid_depth_timewtd", "ask_depth_timewtd",
               "quotes", "quotes_two_sided", "mid", "book_end", "trades", "lots", "mwh", "buy_mwh", "sell_mwh"]


def bucket_table(cdm, s):
    n = len(cdm)
    df = pd.DataFrame({"date": np.repeat(cdm["date"].to_numpy(), N_BUCKETS),
                       "bucket_start": np.tile(STARTS, n),
                       "code": np.repeat(cdm["code"].to_numpy(), N_BUCKETS)})
    for c in ("two_sided_s", "one_sided_s", "quotes", "quotes_two_sided", "trades"):
        df[c] = np.rint(s[c]).astype(np.int64)
    for c in TIMEWTD:
        df[f"{c}_timewtd"] = _div(s[f"{c}_xs"], s["two_sided_s"])
    df["mid"] = s["mid"]
    df["book_end"] = BOOK_STATE[s["book_end"]]
    for c in ("lots", "mwh", "buy_mwh", "sell_mwh"):
        df[c] = s[c]
    return df[BUCKET_COLS]


DAILY_COLS = ["date", "code", "group", "state", "tenor", "ahead", "two_sided_pct", "one_sided_pct",
              "spread_timewtd", "spread_pct_timewtd", "depth_timewtd", "bid_depth_timewtd", "ask_depth_timewtd",
              "quotes", "trades", "lots", "mwh", "buy_mwh", "sell_mwh", "vwap",
              "bid_1600", "ask_1600", "mid_1600", "settle", "eod_volume", "open_interest"]


def daily_table(cdm, s, eod):
    n = len(cdm)
    A = {k: v.reshape(n, N_BUCKETS) for k, v in s.items()}
    tot = {k: v.sum(1) for k, v in A.items() if k not in ("mid", "book_end", "bid_end", "ask_end")}
    d = cdm[["date", "code", "group", "state", "tenor", "ahead"]].copy()
    secs = SESSION_END - SESSION_START
    d["two_sided_pct"] = 100 * tot["two_sided_s"] / secs
    d["one_sided_pct"] = 100 * tot["one_sided_s"] / secs
    for c in TIMEWTD:
        d[f"{c}_timewtd"] = _div(tot[f"{c}_xs"], tot["two_sided_s"])
    d["quotes"] = np.rint(tot["quotes"]).astype(np.int64)
    d["trades"] = np.rint(tot["trades"]).astype(np.int64)
    for c in ("lots", "mwh", "buy_mwh", "sell_mwh"):
        d[c] = tot[c]
    d["vwap"] = _div(tot["px_x_mwh"], tot["mwh"])
    last = N_BUCKETS - 1
    d["bid_1600"], d["ask_1600"] = A["bid_end"][:, last], A["ask_end"][:, last]
    d["mid_1600"] = np.where(A["book_end"][:, last] == 1, A["mid"][:, last], np.nan)
    e = eod.copy()
    if len(e):
        e["code"] = e["code"].astype(str).map(liq.norm_code)
        e = e.drop_duplicates(["date", "code"], keep="last").rename(columns={"volume": "eod_volume"})
        d = d.merge(e[["date", "code", "settle", "eod_volume", "open_interest"]], on=["date", "code"], how="left")
    else:
        d["settle"] = d["eod_volume"] = d["open_interest"] = np.nan
    return d[DAILY_COLS]


TRADE_TABLE_COLS = (["date", "time", "code", "bucket_start", "price", "lots", "mwh", "direction",
                     "sign_method", "sign_tier", "bid_before", "ask_before", "mid_before"]
                    + [f"mid_{h}m" for h in HORIZONS] + ["mid_1600"])


def trade_table(tm, S, S2):
    tt = tm.sort_values(["cd", "sod", "seq"], kind="mergesort").reset_index(drop=True)
    cd, sod = tt["cd"].to_numpy(np.int64), tt["sod"].to_numpy(np.int64)
    ins = (sod >= SESSION_START) & (sod <= SESSION_END)
    out = tt[["date", "time", "code", "price", "volume", "mwh", "direction", "sign_method", "sign_tier",
              "bid_before", "ask_before", "mid_before"]].rename(columns={"volume": "lots"})
    b = tt["bucket"].to_numpy()
    out["bucket_start"] = np.where(b >= 0, STARTS[np.maximum(b, 0)], "")
    for h in list(HORIZONS) + [None]:
        target = np.full(len(tt), SESSION_END) if h is None else np.minimum(sod + 60 * h, SESSION_END)
        _, mid = state_at(S, S2, cd, target, after=sod)
        out["mid_1600" if h is None else f"mid_{h}m"] = np.where(ins, mid, np.nan)
    return out[TRADE_TABLE_COLS]


OFFSCREEN_COLS = ["date", "time", "code", "type", "price", "lots", "mwh", "bid", "ask", "mid"]


def offscreen_table(tl, cdm, S, S2):
    if not len(tl):
        return pd.DataFrame(columns=OFFSCREEN_COLS)
    tl = tl.copy()
    tl["code"] = tl["code"].astype(str).map(liq.norm_code)
    tl["type"] = tl["trade_type"].fillna("").map(OFFSCREEN_TYPES)
    tl = tl[tl["type"].notna() & tl["code"].str.match(_FUTURE)].reset_index(drop=True)
    tl = tl.merge(cdm[["code", "date", "cd"]], on=["code", "date"], how="left")
    cd = tl["cd"].fillna(-1).to_numpy(np.int64)
    k, mid = state_at(S, S2, np.where(cd >= 0, cd, 0), tl["sod"].to_numpy(np.int64))
    has = (cd >= 0) & (k >= 0)
    kk = np.maximum(k, 0)
    tl["bid"] = np.where(has, S["bid"][kk], np.nan) if len(S["key"]) else np.nan
    tl["ask"] = np.where(has, S["ask"][kk], np.nan) if len(S["key"]) else np.nan
    tl["mid"] = np.where(cd >= 0, mid, np.nan)
    tl["lots"] = tl["volume"]
    tl["mwh"] = tl["volume"] * tl["hours"]
    return tl.sort_values(["date", "time", "code"])[OFFSCREEN_COLS]


def build_month(data):
    """The four tables for one month, plus the month's contracts and a few reconciliation sums."""
    q, t = data["quotes"], data["trades"]
    cdm = contract_days(q, t)
    keys = cdm[["code", "date", "cd"]]
    qm, S, S2 = book_states(q.merge(keys, on=["code", "date"]))
    tm = prepare_trades(t.merge(keys, on=["code", "date"]))
    s = bucket_sums(len(cdm), S, S2, qm, tm)
    tables = {"buckets": bucket_table(cdm, s), "daily": daily_table(cdm, s, data["eod"]),
              "trades": trade_table(tm, S, S2), "offscreen": offscreen_table(data["tradelog"], cdm, S, S2)}
    checks = {"lots in buckets": float(s["lots"].sum()),
              "lots of trades 10:00-16:00": float(tm.loc[tm["bucket"] >= 0, "volume"].sum()),
              "bucket seconds over 300": int(((s["two_sided_s"] + s["one_sided_s"]) > INTERVAL + 1e-9).sum()),
              "negative spreads": int((S["spread"][S["two"]] < 0).sum())}
    return cdm, tables, checks


# ==============================================================
# WRITING
# ==============================================================

def compact(df):
    """Round floats; whole-number columns become integers (smaller files, fast writing)."""
    for c in df.columns:
        if df[c].dtype.kind != "f":
            continue
        a = np.round(df[c].to_numpy(), DECIMALS)
        fin = np.isfinite(a)
        if fin.any() and np.all(a[fin] == np.rint(a[fin])) and np.all(np.abs(a[fin]) < 2 ** 53):
            df[c] = (a.astype(np.int64) if fin.all()
                     else pd.array(np.where(fin, a, 0).astype(np.int64), dtype="Int64"))
            if not fin.all():
                df.loc[~fin, c] = pd.NA
        else:
            df[c] = a
    return df


def _write(df, path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    compact(df).to_csv(tmp, index=False)
    os.replace(tmp, path)                    # never leaves a half-written month behind


CONTRACT_COLS = ["code", "group", "load", "state", "period", "year", "kind", "hours"]

NOTES = [
    # table, column, meaning, unit / how to add up
    ("buckets", "date, bucket_start, code", "Day, start of the 5-minute interval (10:00 ... 15:55), contract. Join to contracts on code and to daily on date + code for group, state and tenor.", "keys"),
    ("buckets", "two_sided_s, one_sided_s", "Seconds of the 300 the book had both a bid and an ask / only one side. The rest had no book.", "seconds; sum"),
    ("buckets", "spread_timewtd, spread_pct_timewtd", "Bid-ask spread ($/MWh) and spread as % of the midpoint, averaged over the seconds the book was two-sided, carrying each quote until the next.", "weight by two_sided_s"),
    ("buckets", "bid_depth_timewtd, ask_depth_timewtd", "Lots (= MW) at the best bid / best ask, averaged the same way. Bid minus ask is the order imbalance.", "lots; weight by two_sided_s"),
    ("buckets", "depth_timewtd", "Best depth: the average of bid_depth_timewtd and ask_depth_timewtd. The paper uses its log.", "lots; weight by two_sided_s"),
    ("buckets", "quotes, quotes_two_sided", "Book messages in the bucket, and those with both sides (the RBA paper's observations). quotes = 0 means the spread and depth were carried in from an earlier quote.", "count; sum"),
    ("buckets", "mid", "The paper's last price: midpoint of the book at the end of the bucket; if the book was one-sided then, the latest two-sided midpoint that day. Change in price = mid - previous bucket's mid.", "$/MWh; not additive"),
    ("buckets", "book_end", "The book at the end of the bucket: two-sided, bid only, ask only or none.", "state"),
    ("buckets", "trades, lots, mwh", "On-screen trades, lots and MWh in the bucket (lots = contracts, as in the paper).", "sum"),
    ("buckets", "buy_mwh, sell_mwh", "Buyer- and seller-initiated MWh: trades at the bid or ask, or whose price shows the side (sign_tier quote or visible). Net order flow = buy_mwh - sell_mwh; lots = MWh / hours.", "MWh; sum"),
    ("daily", "date, code, group, state, tenor, ahead", "Contract and day. tenor / ahead: how far the delivery period is from the day (ahead = 1 with group Base quarter is the front quarter).", "keys"),
    ("daily", "two_sided_pct, one_sided_pct", "% of 10:00-16:00 the book was two-sided / one-sided (immediacy: two-sided quote presence).", "% ; weight by session time"),
    ("daily", "spread_timewtd, spread_pct_timewtd, depth_timewtd, bid_depth_timewtd, ask_depth_timewtd", "As in buckets, for 10:00-16:00 (tightness: quoted spread in $/MWh and %; depth at the best prices).", "weight by two_sided_pct"),
    ("daily", "quotes, trades, lots, mwh, buy_mwh, sell_mwh", "As in buckets, for the day. For 10:00-15:50 only (leaving out the settlement window), add up buckets 10:00-15:45.", "sum"),
    ("daily", "vwap", "MWh-weighted average price of on-screen trades.", "$/MWh"),
    ("daily", "bid_1600, ask_1600, mid_1600", "The book at the 16:00 close (comparable with ASX's end-of-day bid and ask). mid_1600 blank unless two-sided.", "$/MWh"),
    ("daily", "settle, eod_volume, open_interest", "From ASX's end-of-day file: settlement price ($/MWh), volume (lots, all trade types) and open interest (lots).", ""),
    ("trades", "date, time, code, bucket_start", "One row per on-screen trade (asx_liquidity.py clean trades), and the bucket it falls in (blank outside 10:00-16:00).", "keys"),
    ("trades", "price, lots, mwh", "Trade price ($/MWh), lots and MWh.", ""),
    ("trades", "direction, sign_method, sign_tier", "buy / sell, how it was found (R5), and sign_tier: quote (at the bid or ask, the paper's rule), visible (same-second or outside quote), inferred (midpoint or tick), none.", ""),
    ("trades", "bid_before, ask_before, mid_before", "The book at the end of the previous second (R5) and its midpoint (blank unless two-sided).", "$/MWh"),
    ("trades", "mid_5m, mid_15m, mid_30m, mid_60m, mid_1600", "Midpoint at min(trade + h, 16:00) and at 16:00: the book's if two-sided, else the latest two-sided midpoint posted at or after the trade; blank if none.", "$/MWh"),
    ("offscreen", "date, time, code, type", "Every block and EFP in the day's tradelog (futures). time is when ASX registered it, not necessarily when it was agreed.", "keys"),
    ("offscreen", "price, lots, mwh", "Price ($/MWh), lots and MWh.", ""),
    ("offscreen", "bid, ask, mid", "The screen book at the end of that second (bid / ask as shown, either may be blank) and the latest two-sided midpoint at or before then.", "$/MWh"),
    ("contracts", "code, group, load, state, period, year, kind, hours", "One row per contract seen. hours = MWh per lot.", ""),
    ("framework", "Tightness: bid-ask and % spread", "daily or buckets spread_timewtd, spread_pct_timewtd", ""),
    ("framework", "Tightness: effective spread", "trades: 2 x |price - mid_before| / mid_before", ""),
    ("framework", "Tightness: traded ('realised') spread", "trades: average buy price minus average sell price per day (MWh-weighted)", ""),
    ("framework", "Tightness: spread decomposition", "trades: price impact 2q(mid_h - mid_before)/mid_before, realised 2q(price - mid_h)/mid_before, q = +1 buy, -1 sell", ""),
    ("framework", "Immediacy: trades per day; days with trades", "daily: trades", ""),
    ("framework", "Immediacy: two-sided quote presence", "daily: two_sided_pct; buckets: two_sided_s / 300", ""),
    ("framework", "Depth: quote depth at best prices", "daily or buckets depth_timewtd; bid_depth_timewtd - ask_depth_timewtd for order imbalance (lots = MW)", ""),
    ("framework", "Depth: price impact (RBA)", "buckets: change in mid on buy_mwh - sell_mwh (or 30-second sums from trades)", ""),
    ("framework", "Depth: Amihud ratio", "daily: |change in settle| / settle over mwh (or eod_volume x hours)", ""),
    ("framework", "Depth: block and EFP share; block price gap", "offscreen: mwh by type vs daily mwh; |price - mid| / mid, MWh-weighted", ""),
    ("framework", "Resiliency: spread recovery; market-efficiency coefficient", "daily spreads around events; variance of daily vs 5-minute mid changes (buckets: mid)", ""),
]


# ==============================================================
# RUN
# ==============================================================

def run_tables(root=ROOT, rebuild=False, clean=True):
    log = logging.getLogger(LOGGER)
    t0 = datetime.now()
    if clean:
        liq.run_clean(root)
    out_dir = os.path.join(root, "tables")
    held = scan_raw(root)
    months = month_days(root)
    sigs = signatures(root, held, months)
    built = load_built(out_dir)
    files = lambda m: [os.path.join(out_dir, t, f"{m}.csv") for t in TABLES]      # noqa: E731
    todo = [m for m in sorted(months) if rebuild or built.get(m, {}).get("signature") != sigs[m]
            or not all(os.path.exists(p) for p in files(m))]
    gone = [m for m in built if m not in months]
    if not todo and not gone:
        log.info(f"TABLES: {len(months)} months up to date ({sum(map(len, months.values()))} days) "
                 f"-> {out_dir} [{(datetime.now() - t0).seconds}s]")
        return
    log.info(f"TABLES: {len(todo)} of {len(months)} months to build" + (f", {len(gone)} to remove" if gone else ""))

    cpath = os.path.join(out_dir, "contracts.csv")
    contracts = pd.read_csv(cpath, dtype=str) if os.path.exists(cpath) else pd.DataFrame(columns=CONTRACT_COLS)
    for m in todo:
        t1 = datetime.now()
        cdm, tables, chk = build_month(read_month(root, held, months[m]))
        for name, df in tables.items():
            _write(df, os.path.join(out_dir, name, f"{m}.csv"))
        new = cdm.drop_duplicates("code")[CONTRACT_COLS].copy()
        for c in ("year", "hours"):                     # 2027, not 2027.0
            new[c] = pd.to_numeric(new[c], errors="coerce").round().astype("Int64")
        new = new.astype(str).replace("<NA>", "")
        contracts = pd.concat([contracts[~contracts["code"].isin(new["code"])], new], ignore_index=True)
        built[m] = {"month": m, "days": len(months[m]), "first_day": months[m][0], "last_day": months[m][-1],
                    "signature": sigs[m], "version": VERSION, "built": f"{datetime.now():%Y-%m-%d %H:%M}",
                    "bucket_rows": len(tables["buckets"]), "trades": len(tables["trades"]),
                    "offscreen": len(tables["offscreen"])}
        bad = []
        if abs(chk["lots in buckets"] - chk["lots of trades 10:00-16:00"]) > 1e-6:
            bad.append(f"lots {chk['lots in buckets']:,.0f} in buckets vs {chk['lots of trades 10:00-16:00']:,.0f} traded")
        if chk["bucket seconds over 300"]:
            bad.append(f"{chk['bucket seconds over 300']} buckets with over 300 seconds")
        if chk["negative spreads"]:
            bad.append(f"{chk['negative spreads']} negative spreads")
        log.info(f"  {m}: {len(months[m])} days, {len(cdm):,} contract-days, {len(tables['buckets']):,} bucket rows, "
                 f"{len(tables['trades']):,} trades, {len(tables['offscreen']):,} off-screen "
                 f"[{(datetime.now() - t1).seconds}s]")
        for b in bad:
            log.warning(f"  {m}: CHECK FAILED - {b}")
    for m in gone:
        for p in files(m):
            if os.path.exists(p):
                os.remove(p)
        built.pop(m, None)
        log.info(f"  {m}: removed (no usable days left)")

    _write(contracts.sort_values("code").reset_index(drop=True), cpath)
    _write(pd.DataFrame([built[m] for m in sorted(built)]), os.path.join(out_dir, "built.csv"))
    pd.DataFrame(NOTES, columns=["table", "column", "meaning", "unit / how to add up"]).to_csv(
        os.path.join(out_dir, "notes.csv"), index=False)
    log.info(f"TABLES done -> {out_dir} [{(datetime.now() - t0).seconds}s]")


def main(argv=None):
    p = argparse.ArgumentParser(description="Monthly liquidity tables from the clean daily files (incremental)")
    p.add_argument("--root", default=ROOT, help="ticker_history folder (default: %(default)s)")
    p.add_argument("--rebuild", action="store_true", help="rebuild every month")
    p.add_argument("--no-clean", action="store_true", help="skip cleaning new days first")
    args = p.parse_args(argv)
    log = setup_logging(args.root, "liquidity.log")
    try:
        run_tables(args.root, args.rebuild, not args.no_clean)
    except PermissionError as e:
        log.error(f"Can't write {e.filename}: it's open in another program (Excel?). Close it and run again.")
        return 3
    return 0


if __name__ == "__main__":
    code = main()
    if code:
        sys.exit(code)

"""
ASX Energy - describe the cleaned dataset
=========================================

Reads the files written by `asx_liquidity.py export` and writes tables and charts that
describe the data: how much there is, where trading happens, how often each contract trades
and is quoted, and when in the day. They describe the dataset that the RBA RDP 2025-07
liquidity measures will be built from; the measures themselves come later, from the
5-minute buckets.

Inputs (under ticker_history/)
  export/trades_all.csv            on-screen trades (required)
  export/quotes_all.csv            book messages (required)
  export/excluded_trades_all.csv   other ticker trades (optional: summary counts by reason)
  raw/tradelog/<yyyy>/<yyyymmdd>.csv  every trade with its type (optional: exchange volume)
  clean/daily_qa.csv               days left out of the export (optional)
  ticker_describe.bat runs the export first so these are up to date.

Outputs (export/describe/), <tag> = "all", or <first>_<last> with --start/--end
  describe_<tag>.xlsx   every table, one sheet each, and a 'notes' sheet saying what each
                        table and column means
  <table>_<tag>.csv     the same tables as CSV
  <chart>_<tag>.png     charts; the numbers behind each are in the matching table

Tables
  summary      the sample, data points, trading, concentration, trade direction, exclusions
  monthly      trading activity per day, averaged by month
  daily        one row per trading day
  by_market    on-screen trades, lots and MWh by contract group (e.g. Base quarter) and state
  by_tenor     trades by how far ahead the contract's delivery period is at the trade date
  contracts    one row per contract: trades, days traded, 5-minute intervals with a trade, a
               book message and a two-sided quote, share of the session two-sided, typical
               spread (in $ and in price steps) and depth
  intraday     average per day in each 5-minute interval from 10:00 to 16:00
  trade_size   trades by lots per trade
  spread_steps / spread_values
               how wide spreads are, in minimum price steps of $0.01, and the most common spreads
  tradelog_types / tradelog_groups / tradelog_monthly
               the on-screen share of all exchange volume (blocks and EFPs never reach the book),
               read from the raw tradelog files of the exported days

Book descriptors are time-weighted over the 10:00-16:00 session: each book message holds
until the contract's next message that day. Before a contract's first message of the day the
book counts as empty, and a contract counts as listed on every exported day from the first to
the last day it appears.

Commands
  python asx_describe.py                                    everything in the export
  python asx_describe.py --start 20260101 --end 20260630    a date range within it
"""

import argparse
import calendar
import logging
import os
import re
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

import numpy as np
import pandas as pd

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.ticker import FuncFormatter, MaxNLocator  # noqa: E402

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from asx_ticker_history import ROOT, LOGGER, setup_logging, scan_raw  # noqa: E402  same folder

# ==============================================================
# CONFIG
# ==============================================================

SESSION_START = 10 * 3600            # 10:00:00, seconds after midnight
SESSION_END = 16 * 3600              # 16:00:00
INTERVAL = 300                       # 5 minutes, as in the RBA paper
N_INTERVALS = (SESSION_END - SESSION_START) // INTERVAL      # 72
TOP_CONTRACTS = 20                   # contracts shown in the contract charts
TOP_MARKETS = 15                     # contract group x state rows shown in the by_market chart
TENOR_CAP = 8                        # base quarters this far ahead or more are grouped in the chart

TICK = 0.01                          # minimum price step, $/MWh, for all AU electricity futures
                                     # (ASX 24 contract specifications)
SPREAD_BUCKETS = [(0, 0, "0 (bid = ask)"), (1, 1, "1"), (2, 2, "2"), (3, 5, "3-5"), (6, 10, "6-10"),
                  (11, 25, "11-25"), (26, 50, "26-50"), (51, 100, "51-100"), (101, 10**9, "over 100")]
TOP_SPREAD_VALUES = 15               # most common spreads listed for the top 10 contracts
READ_THREADS = 16                    # raw tradelog files read at once (network drive)
TRADE_TYPES = {"N": "on-screen", "B": "block", "X": "block", "E": "EFP", "Z": "strip leg"}
_FUTURE = re.compile(r"^[A-Z]{3}\d{4}F?$")       # tradelog futures codes: BNH2027, HNZ2027F
_CODE_LOAD = {"B": ("Base", "quarter"), "P": ("Peak", "quarter"), "M": ("Morning peak", "quarter"),
              "N": ("Evening peak", "quarter"), "G": ("Cap", "quarter"), "E": ("Base", "month"),
              "H": ("Base", "strip"), "D": ("Peak", "strip"), "J": ("Morning peak", "strip"),
              "L": ("Evening peak", "strip"), "R": ("Cap", "strip")}
_STATE = {"N": "NSW", "V": "VIC", "Q": "QLD", "S": "SA"}

SIZE_BUCKETS = [(1, 1, "1"), (2, 2, "2"), (3, 3, "3"), (4, 4, "4"), (5, 5, "5"),
                (6, 10, "6-10"), (11, 20, "11-20"), (21, 50, "21-50"), (51, 10**9, "51+")]

# chart style: one colour per chart, the deck's red; text in ink, hairline grid
INK, MUTED, GRID, PAPER, MARK = "#1B1B1B", "#555555", "#E3E3E0", "#FFFFFF", "#A31F34"

TRADE_COLS = ["date", "time", "code", "product", "load", "state", "period", "year",
              "price", "volume", "mwh", "direction", "sign_method", "in_session"]
QUOTE_COLS = ["date", "time", "seq", "code", "load", "state", "period", "year",
              "quote_type", "spread", "midpoint", "depth", "in_session"]
CLASS = ["load", "state", "period", "year"]
STR = {c: str for c in ["date", "time", "code", "product", "load", "state", "period",
                        "direction", "sign_method", "quote_type", "reason"]}

MONTH_NUM = {calendar.month_name[i]: i for i in range(1, 13)}
STATES = ["NSW", "VIC", "QLD", "SA"]


# ==============================================================
# LOADING
# ==============================================================

def _read(path, cols, required=True, dtype=None):
    log = logging.getLogger(LOGGER)
    if not os.path.exists(path):
        if required:
            raise SystemExit(f"{path} not found. Run ticker_describe.bat (or asx_liquidity.py export) first.")
        log.info(f"  {os.path.basename(path)} not found - skipped")
        return None
    t0 = datetime.now()
    header = pd.read_csv(path, nrows=0).columns
    df = pd.read_csv(path, usecols=[c for c in cols if c in header], dtype=dtype or STR,
                     keep_default_na=False, na_values=[""], low_memory=False)
    log.info(f"  read {os.path.basename(path)}: {len(df):,} rows in {(datetime.now() - t0).seconds}s")
    return df


def _sod(time_col):
    """Seconds after midnight from HH:MM:SS."""
    t = time_col.fillna("00:00:00").str.split(":", expand=True).astype(int)
    return t[0] * 3600 + t[1] * 60 + t[2]


def _in_range(df, start, end):
    if df is None:
        return None
    keep = pd.Series(True, index=df.index)
    if start:
        keep &= df["date"] >= start
    if end:
        keep &= df["date"] <= end
    return df[keep].copy()


def load_data(root, start, end):
    exp = os.path.join(root, "export")
    trades = _in_range(_read(os.path.join(exp, "trades_all.csv"), TRADE_COLS), start, end)
    quotes = _in_range(_read(os.path.join(exp, "quotes_all.csv"), QUOTE_COLS,       # class columns as
                             dtype={**STR, **dict.fromkeys(CLASS, "category")}), start, end)   # categories: less memory
    excluded = _in_range(_read(os.path.join(exp, "excluded_trades_all.csv"),
                               ["date", "reason", "volume"], required=False), start, end)
    qa_path = os.path.join(root, "clean", "daily_qa.csv")
    qa = None
    if os.path.exists(qa_path):
        qa = pd.read_csv(qa_path, usecols=["date", "use_day", "why_excluded"], dtype=str,
                         keep_default_na=False)
        qa["date"] = pd.to_datetime(qa["date"], format="%Y%m%d").dt.strftime("%Y-%m-%d")
        qa = _in_range(qa, start, end)
    if trades.empty and quotes.empty:
        raise SystemExit("No trades or book messages in that date range.")

    for c in ("price", "volume", "mwh", "year", "in_session"):
        trades[c] = pd.to_numeric(trades[c], errors="coerce")
    trades["sod"] = _sod(trades["time"])
    for c in ("seq", "spread", "midpoint", "depth", "in_session"):
        quotes[c] = pd.to_numeric(quotes[c], errors="coerce")
    quotes["sod"] = _sod(quotes["time"])
    if excluded is not None:
        excluded["volume"] = pd.to_numeric(excluded["volume"], errors="coerce")
    return trades, quotes, excluded, qa


# ==============================================================
# CONTRACT GROUPS AND TENOR
# ==============================================================

def period_kind(period):
    if period in ("Q1", "Q2", "Q3", "Q4"):
        return "quarter"
    if period == "Cal":
        return "Cal strip"
    if period == "Fin":
        return "Fin strip"
    if period in MONTH_NUM:
        return "month"
    return "other"


def contract_group(load, period):
    load = (load or "Other") if isinstance(load, str) else "Other"
    load = load[:1] + load[1:].lower()            # Morning Peak -> Morning peak
    return f"{load} {period_kind(period)}"


def add_groups(trades):
    pairs = trades[["load", "period"]].drop_duplicates()
    pairs["group"] = [contract_group(l, p) for l, p in zip(pairs["load"], pairs["period"])]
    pairs["kind"] = [period_kind(p) for p in pairs["period"]]
    return trades.merge(pairs, on=["load", "period"], how="left")


def add_tenor(trades):
    """Steps from the trade date to the contract's delivery period: quarters for quarter
    contracts, months for months, years for strips. 0 = the period is under way."""
    d = pd.to_datetime(trades["date"])
    ty, tm = d.dt.year, d.dt.month
    tq = (tm - 1) // 3 + 1
    year = trades["year"]
    q = pd.to_numeric(trades["period"].str.extract(r"^Q([1-4])$")[0], errors="coerce")
    m = trades["period"].map(MONTH_NUM)
    ahead = pd.Series(np.nan, index=trades.index)
    kind = trades["kind"]
    ahead = ahead.mask(kind == "quarter", (year * 4 + q) - (ty * 4 + tq))
    ahead = ahead.mask(kind == "month", (year * 12 + m) - (ty * 12 + tm))
    ahead = ahead.mask(kind == "Cal strip", year - ty)
    ahead = ahead.mask(kind == "Fin strip", year - (ty + (tm >= 7).astype(int)))   # Fin 2027 = Jul 26-Jun 27
    trades["ahead"] = ahead
    return trades


def tenor_label(kind, n):
    if pd.isna(n):
        return "unknown"
    n = int(n)
    unit = {"quarter": "quarter", "month": "month", "Cal strip": "year", "Fin strip": "year"}.get(kind)
    if unit is None:
        return "unknown"
    if n <= 0:
        return f"current {unit}" if n == 0 else f"{-n} {unit}{'s' if n < -1 else ''} past"
    return f"{n} {unit}{'s' if n > 1 else ''} ahead"


# ==============================================================
# BOOK: TIME-WEIGHTED
# ==============================================================

def book_durations(quotes):
    """Seconds of the 10:00-16:00 session each book message holds for (until the contract's
    next message that day, or 16:00)."""
    q = quotes.sort_values(["code", "date", "sod", "seq"], kind="mergesort")
    nxt = q.groupby(["code", "date"], sort=False)["sod"].shift(-1).fillna(SESSION_END)
    start = q["sod"].clip(lower=SESSION_START)
    end = nxt.clip(upper=SESSION_END)
    q = q.assign(start=start, end=end, held=(end - start).clip(lower=0))
    return q


def wmedian(values, weights):
    ok = (weights > 0) & np.isfinite(values)
    v, w = values[ok], weights[ok]
    if not len(v):
        return np.nan
    o = np.argsort(v, kind="mergesort")
    v, c = v[o], np.cumsum(w[o])
    return float(v[np.searchsorted(c, c[-1] / 2)])


def two_sided_spans(q):
    two = q[(q["quote_type"] == "Two-sided") & (q["held"] > 0)].copy()
    two["steps"] = np.rint(two["spread"] / TICK)
    return two


def book_by_contract(two):
    two = two.assign(spread_pct=100 * two["spread"] / two["midpoint"])
    rows = []
    for code, g in two.groupby("code", sort=False):
        w = g["held"].to_numpy(float)
        rows.append({"code": code, "two_sided_seconds": w.sum(),
                     "median_spread": wmedian(g["spread"].to_numpy(float), w),
                     "median_spread_steps": wmedian(g["steps"].to_numpy(float), w),
                     "median_spread_pct": wmedian(g["spread_pct"].to_numpy(float), w),
                     "pct_two_sided_at_min_spread": 100 * w[g["steps"].to_numpy() <= 1].sum() / w.sum(),
                     "median_depth": wmedian(g["depth"].to_numpy(float), w)})
    cols = ["code", "two_sided_seconds", "median_spread", "median_spread_steps", "median_spread_pct",
            "pct_two_sided_at_min_spread", "median_depth"]
    return pd.DataFrame(rows, columns=cols)


def interval_coverage(q, two):
    """Per contract: 5-minute intervals (10:00-16:00) with at least one book message, and with a
    two-sided quote for at least part of the interval when each message holds until the next."""
    ins = q[q["in_session"] == 1]
    msg = (ins.assign(iv=_interval(ins["sod"])).drop_duplicates(["code", "date", "iv"])
           .groupby("code").size().rename("intervals_book_msg"))
    code_i, codes = pd.factorize(two["code"])
    day_i, days = pd.factorize(two["date"])
    iv0 = ((two["start"].to_numpy() - SESSION_START) // INTERVAL).astype(np.int64)
    iv1 = ((two["end"].to_numpy() - 1 - SESSION_START) // INTERVAL).astype(np.int64)
    n = iv1 - iv0 + 1
    first = np.repeat(np.cumsum(n) - n, n)
    rows = np.repeat(np.arange(len(n)), n)
    iv = iv0[rows] + (np.arange(n.sum()) - first)
    key = np.unique((code_i[rows].astype(np.int64) * len(days) + day_i[rows]) * N_INTERVALS + iv)
    counts = np.bincount(key // (len(days) * N_INTERVALS), minlength=len(codes))
    two_iv = pd.Series(counts, index=codes, name="intervals_two_sided")
    return pd.concat([msg, two_iv], axis=1).fillna(0)


# ==============================================================
# TABLES
# ==============================================================

def _interval(sod):
    return ((sod - SESSION_START) // INTERVAL).clip(0, N_INTERVALS - 1)


def contract_info(trades, quotes):
    """State, period, year and group per contract, from the trades file or, for contracts
    that were quoted but never traded, the quotes file."""
    qi = quotes.drop_duplicates("code")[["code"] + CLASS].copy()
    for col in CLASS:
        qi[col] = qi[col].astype(object)
    qi["year"] = pd.to_numeric(qi["year"], errors="coerce")
    info = pd.concat([trades.drop_duplicates("code")[["code"] + CLASS], qi]).drop_duplicates("code")
    info["group"] = [contract_group(l, p) for l, p in zip(info["load"], info["period"])]
    return info.set_index("code")[["group", "state", "period", "year"]]


def table_contracts(trades, q, two, days):
    """One row per contract seen in quotes or trades."""
    seen = pd.concat([q[["code", "date"]], trades[["code", "date"]]]).groupby("code")["date"]
    c = pd.DataFrame({"first_day": seen.min(), "last_day": seen.max()})
    days_arr = np.array(days, dtype=str)
    c["days_listed"] = (np.searchsorted(days_arr, c["last_day"].to_numpy(dtype=str), side="right")
                        - np.searchsorted(days_arr, c["first_day"].to_numpy(dtype=str), side="left"))
    c["days_quoted"] = q.groupby("code")["date"].nunique()

    t = trades.assign(value=trades["price"] * trades["mwh"])
    agg = t.groupby("code").agg(trades=("volume", "size"), lots=("volume", "sum"), mwh=("mwh", "sum"),
                                value=("value", "sum"), days_traded=("date", "nunique"))
    ins = t[t["in_session"] == 1]
    agg["intervals_traded"] = (ins.assign(iv=_interval(ins["sod"]))
                               .drop_duplicates(["code", "date", "iv"]).groupby("code").size())
    c = (c.join(contract_info(trades, q)).join(agg).join(interval_coverage(q, two))
          .join(book_by_contract(two).set_index("code")))
    for col in ("trades", "lots", "mwh", "value", "days_traded", "intervals_traded", "days_quoted",
                "two_sided_seconds", "intervals_book_msg", "intervals_two_sided"):
        c[col] = c[col].fillna(0)
    total = c["trades"].sum()
    c = c.sort_values(["trades", "two_sided_seconds"], ascending=False)
    c["rank"] = np.arange(1, len(c) + 1)
    c["share_trades_pct"] = 100 * c["trades"] / total if total else 0
    c["cum_share_trades_pct"] = c["share_trades_pct"].cumsum()
    c["share_mwh_pct"] = 100 * c["mwh"] / c["mwh"].sum() if c["mwh"].sum() else 0
    c["trades_per_listed_day"] = c["trades"] / c["days_listed"]
    c["pct_days_traded"] = 100 * c["days_traded"] / c["days_listed"]
    c["pct_intervals_traded"] = 100 * c["intervals_traded"] / (c["days_listed"] * N_INTERVALS)
    c["pct_intervals_book_msg"] = 100 * c["intervals_book_msg"] / (c["days_listed"] * N_INTERVALS)
    c["pct_intervals_two_sided"] = 100 * c["intervals_two_sided"] / (c["days_listed"] * N_INTERVALS)
    c["pct_session_two_sided"] = 100 * c["two_sided_seconds"] / (c["days_listed"] * (SESSION_END - SESSION_START))
    c = c.reset_index().rename(columns={"index": "code"})
    cols = ["rank", "code", "group", "state", "period", "year", "first_day", "last_day", "days_listed",
            "days_quoted", "days_traded", "pct_days_traded", "trades", "trades_per_listed_day",
            "share_trades_pct", "cum_share_trades_pct", "lots", "mwh", "share_mwh_pct", "value",
            "intervals_traded", "pct_intervals_traded", "pct_intervals_book_msg", "pct_intervals_two_sided",
            "pct_session_two_sided", "median_spread", "median_spread_steps", "median_spread_pct",
            "pct_two_sided_at_min_spread", "median_depth"]
    return c[cols]


def table_daily(trades, quotes):
    t = trades.assign(value=trades["price"] * trades["mwh"])
    d = t.groupby("date").agg(trades=("volume", "size"), lots=("volume", "sum"), mwh=("mwh", "sum"),
                              value=("value", "sum"), contracts_traded=("code", "nunique"))
    b = quotes.groupby("date").agg(book_msgs=("code", "size"), contracts_quoted=("code", "nunique"))
    b["book_msgs_in_session"] = quotes[quotes["in_session"] == 1].groupby("date").size()
    out = b.join(d, how="outer").fillna(0).reset_index()
    return out[["date", "book_msgs", "book_msgs_in_session", "contracts_quoted", "trades", "lots",
                "mwh", "value", "contracts_traded"]]


def table_monthly(daily):
    m = daily.assign(month=daily["date"].str[:7]).groupby("month")
    out = m.agg(trading_days=("date", "size"), trades_per_day=("trades", "mean"),
                lots_per_day=("lots", "mean"), mwh_per_day=("mwh", "mean"),
                contracts_traded_per_day=("contracts_traded", "mean"),
                book_msgs_per_day=("book_msgs", "mean"))
    return out.reset_index()


def table_by_market(trades, n_days):
    g = trades.groupby(["group", "state"]).agg(contracts_traded=("code", "nunique"), trades=("volume", "size"),
                                               lots=("volume", "sum"), mwh=("mwh", "sum")).reset_index()
    g["share_trades_pct"] = 100 * g["trades"] / g["trades"].sum()
    g["share_mwh_pct"] = 100 * g["mwh"] / g["mwh"].sum()
    g["trades_per_day"] = g["trades"] / n_days
    return g.sort_values("trades", ascending=False).reset_index(drop=True)


def table_by_market_pivot(by_market):
    p = by_market.pivot_table(index="group", columns="state", values="share_trades_pct", aggfunc="sum",
                              fill_value=0)
    p = p[[s for s in STATES if s in p.columns] + [s for s in p.columns if s not in STATES]]
    p["All states"] = p.sum(axis=1)
    p = p.sort_values("All states", ascending=False)
    p.loc["All groups"] = p.sum()
    return p.round(2).reset_index().rename(columns={"group": "share of on-screen trades, %"})


def table_by_tenor(trades):
    t = trades.copy()
    t["ahead_key"] = t["ahead"].fillna(-999)
    g = t.groupby(["group", "kind", "ahead_key"]).agg(trades=("volume", "size"), lots=("volume", "sum"),
                                                      mwh=("mwh", "sum")).reset_index()
    g["ahead"] = g["ahead_key"].replace(-999, np.nan)
    g["tenor"] = [tenor_label(k, n) for k, n in zip(g["kind"], g["ahead"])]
    g["share_of_group_trades_pct"] = 100 * g["trades"] / g.groupby("group")["trades"].transform("sum")
    g["share_of_all_trades_pct"] = 100 * g["trades"] / g["trades"].sum()
    order = g.groupby("group")["trades"].transform("sum")
    g = g.assign(_o=order).sort_values(["_o", "group", "ahead_key"], ascending=[False, True, True])
    return g[["group", "ahead", "tenor", "trades", "lots", "mwh", "share_of_group_trades_pct",
              "share_of_all_trades_pct"]].reset_index(drop=True)


def table_intraday(trades, quotes, n_days):
    ins = trades[trades["in_session"] == 1].assign(iv=lambda d: _interval(d["sod"]))
    qin = quotes[quotes["in_session"] == 1].assign(iv=lambda d: _interval(d["sod"]))
    iv = pd.DataFrame({"iv": range(N_INTERVALS)})
    t = ins.groupby("iv").agg(trades=("volume", "size"), lots=("volume", "sum"), mwh=("mwh", "sum"),
                              days_with_trade=("date", "nunique"))
    b = qin.groupby("iv").size().rename("book_msgs")
    out = iv.set_index("iv").join(t).join(b).fillna(0).reset_index()
    start = SESSION_START + out["iv"] * INTERVAL
    out["interval"] = [f"{s // 3600:02d}:{s % 3600 // 60:02d}" for s in start]
    out["trades_per_day"] = out["trades"] / n_days
    out["lots_per_day"] = out["lots"] / n_days
    out["mwh_per_day"] = out["mwh"] / n_days
    out["book_msgs_per_day"] = out["book_msgs"] / n_days
    out["pct_days_with_trade"] = 100 * out["days_with_trade"] / n_days
    out["share_of_trades_pct"] = 100 * out["trades"] / out["trades"].sum() if out["trades"].sum() else 0
    return out[["interval", "trades_per_day", "lots_per_day", "mwh_per_day", "book_msgs_per_day",
                "pct_days_with_trade", "share_of_trades_pct", "trades"]]


def table_trade_size(trades):
    rows = []
    v = trades["volume"]
    for lo, hi, label in SIZE_BUCKETS:
        sel = trades[(v >= lo) & (v <= hi)]
        rows.append({"lots_per_trade": label, "trades": len(sel), "lots": sel["volume"].sum(),
                     "mwh": sel["mwh"].sum()})
    out = pd.DataFrame(rows)
    out["share_trades_pct"] = 100 * out["trades"] / out["trades"].sum()
    out["share_lots_pct"] = 100 * out["lots"] / out["lots"].sum()
    return out


def table_spread_steps(two, top_codes):
    """Time two-sided, by spread in price steps of $0.01: the 10 most-traded contracts and all."""
    out = pd.DataFrame({"spread_steps": [b[2] for b in SPREAD_BUCKETS],
                        "spread_dollars": [f"{lo * TICK:.2f}" if lo == hi else
                                           f"{lo * TICK:.2f}-{hi * TICK:.2f}" if hi < 10**9 else
                                           f"over {(lo - 1) * TICK:.2f}" for lo, hi, _ in SPREAD_BUCKETS]})
    for name, g in (("top10_two_sided_time_pct", two[two["code"].isin(top_codes)]),
                    ("all_two_sided_time_pct", two)):
        total = g["held"].sum()
        out[name] = [100 * g.loc[g["steps"].between(lo, hi), "held"].sum() / total if total else 0
                     for lo, hi, _ in SPREAD_BUCKETS]
    return out


def table_spread_values(two, top_codes):
    """The most common spreads for the 10 most-traded contracts, by share of their two-sided time."""
    g = two[two["code"].isin(top_codes)]
    v = g.groupby("steps")["held"].sum().sort_values(ascending=False)
    out = pd.DataFrame({"spread_dollars": v.index * TICK, "spread_steps": v.index,
                        "two_sided_time_pct": 100 * v.to_numpy() / v.sum()})
    out["cum_pct"] = out["two_sided_time_pct"].cumsum()
    return out.head(TOP_SPREAD_VALUES).reset_index(drop=True)


# ==============================================================
# TRADELOG: ON-SCREEN SHARE OF EXCHANGE VOLUME
# ==============================================================

def tradelog_group(code):
    load, kind = _CODE_LOAD.get(code[:1], ("Other", "other"))
    if kind == "strip":
        kind = {"Z": "Cal strip", "M": "Fin strip"}.get(code[2:3], "strip")
    return f"{load} {kind}", _STATE.get(code[1:2], code[1:2])


def load_tradelog(root, days):
    """Every tradelog row for the exported days, with type, market, group and MWh."""
    log = logging.getLogger(LOGGER)
    held = scan_raw(root)
    want = [(d, held.get(("tradelog", d.replace("-", "")))) for d in days]
    paths = [(d, p) for d, p in want if p]
    if not paths:
        log.info("  no raw tradelog files for these days - exchange volume skipped")
        return None

    def one(item):
        d, path = item
        df = pd.read_csv(path, usecols=["code", "trade_type", "volume", "hours"], dtype=str,
                         keep_default_na=False, na_values=[""])
        return df.assign(date=d)

    t0 = datetime.now()
    with ThreadPoolExecutor(READ_THREADS) as pool:
        tl = pd.concat(list(pool.map(one, paths)), ignore_index=True)
    log.info(f"  read {len(paths)} raw tradelog files: {len(tl):,} rows in {(datetime.now() - t0).seconds}s"
             + (f" ({len(want) - len(paths)} days have none)" if len(want) > len(paths) else ""))
    tl["code"] = tl["code"].fillna("").str.strip().str.upper()
    tl["market"] = np.where(tl["code"].str.match(_FUTURE), "futures", "options")
    tl["type"] = tl["trade_type"].fillna("").map(TRADE_TYPES).fillna(tl["trade_type"].fillna("blank"))
    tl["volume"] = pd.to_numeric(tl["volume"], errors="coerce").fillna(0)
    tl["mwh"] = tl["volume"] * pd.to_numeric(tl["hours"], errors="coerce")
    codes = tl.loc[tl["market"] == "futures", "code"].drop_duplicates()
    gs = pd.DataFrame([(c, *tradelog_group(c)) for c in codes], columns=["code", "group", "state"])
    return tl.merge(gs, on="code", how="left")


def _shares(df, by):
    """Lots and MWh by `by` + type, with each type's share of the total excluding strip legs
    (a strip leg repeats part of a strip trade already counted under the strip's own code)."""
    g = df.groupby(by + ["type"]).agg(rows=("volume", "size"), lots=("volume", "sum"),
                                      mwh=("mwh", "sum")).reset_index()
    real = g["type"] != "strip leg"
    for col in ("lots", "mwh"):
        tot = g[real].groupby(by)[col].transform("sum") if by else g.loc[real, col].sum()
        g[f"share_{col}_pct"] = (100 * g[col] / tot).where(real)
    return g


def table_tradelog_types(tl):
    return _shares(tl, ["market"]).sort_values(["market", "lots"], ascending=[True, False]).reset_index(drop=True)


def table_tradelog_groups(tl):
    """On-screen share of each futures contract group's exchange volume."""
    f = tl[(tl["market"] == "futures") & (tl["type"] != "strip leg")]
    g = f.groupby(["group", "type"]).agg(lots=("volume", "sum"), mwh=("mwh", "sum"))
    mwh = g["mwh"].unstack(fill_value=0)
    lots = g["lots"].unstack(fill_value=0)
    out = pd.DataFrame({"total_lots": lots.sum(axis=1), "total_mwh": mwh.sum(axis=1)})
    for t in ("on-screen", "block", "EFP"):
        out[f"{t.replace('-', '').lower()}_mwh"] = mwh[t] if t in mwh else 0
    out["onscreen_share_lots_pct"] = 100 * (lots["on-screen"] if "on-screen" in lots else 0) / out["total_lots"]
    out["onscreen_share_mwh_pct"] = 100 * out["onscreen_mwh"] / out["total_mwh"]
    out["share_of_all_futures_mwh_pct"] = 100 * out["total_mwh"] / out["total_mwh"].sum()
    return out.sort_values("total_mwh", ascending=False).reset_index()


def table_tradelog_monthly(tl):
    f = tl[(tl["market"] == "futures") & (tl["type"] != "strip leg")]
    m = f.assign(month=f["date"].str[:7]).pivot_table(index="month", columns="type", values="mwh",
                                                      aggfunc="sum", fill_value=0)
    out = pd.DataFrame({"total_mwh": m.sum(axis=1)})
    for t in ("on-screen", "block", "EFP"):
        out[f"{t.replace('-', '').lower()}_share_mwh_pct"] = 100 * (m[t] if t in m else 0) / out["total_mwh"]
    return out.reset_index()


def table_summary(trades, quotes, excluded, qa, daily, contracts, days, two, tl):
    rows = []

    def add(section, figure, value, note=""):
        rows.append({"section": section, "figure": figure, "value": value, "note": note})

    n_days = len(days)
    add("Sample", "First day", days[0])
    add("Sample", "Last day", days[-1])
    add("Sample", "Trading days in the export", n_days)
    if qa is not None:
        out = qa[qa["use_day"] == "no"]
        add("Sample", "Days left out (daily_qa use_day = no)", len(out),
            "; ".join(f"{d}: {w}" for d, w in zip(out["date"], out["why_excluded"])))

    n_book, n_tr = len(quotes), len(trades)
    add("Data points", "Book messages (rows in quotes)", n_book)
    add("Data points", "Book messages, 10:00-16:00", int((quotes["in_session"] == 1).sum()))
    add("Data points", "On-screen trades (rows in trades)", n_tr)
    add("Data points", "On-screen trades, 10:00-16:00", int((trades["in_session"] == 1).sum()))
    add("Data points", "Book messages, % of data points", round(100 * n_book / (n_book + n_tr), 1),
        "book messages / (book messages + trades)")
    add("Data points", "Contracts with book messages", int(quotes["code"].nunique()))
    add("Data points", "Contracts traded on screen", int(trades["code"].nunique()))

    add("Trading", "Lots traded", int(trades["volume"].sum()))
    add("Trading", "MWh traded", int(round(trades["mwh"].sum())))
    add("Trading", "Value traded, $", int(round((trades["price"] * trades["mwh"]).sum())), "price x MWh")
    tpd = daily.set_index("date")["trades"]
    add("Trading", "Trades per day, mean", round(tpd.mean(), 1))
    add("Trading", "Trades per day, median", round(tpd.median(), 1))
    add("Trading", "Trades on the quietest day", int(tpd.min()), tpd.idxmin())
    add("Trading", "Trades on the busiest day", int(tpd.max()), tpd.idxmax())
    add("Trading", "Lots per trade, mean", round(trades["volume"].mean(), 2))
    add("Trading", "Lots per trade, median", float(trades["volume"].median()))
    add("Trading", "MWh per trade, median", float(trades["mwh"].median()))

    traded = contracts[contracts["trades"] > 0]
    for pct in (50, 80, 90):
        n = int((traded["cum_share_trades_pct"] < pct - 1e-9).sum() + 1)
        add("Concentration", f"Contracts making up {pct}% of trades", n,
            f"of {len(traded)} contracts traded")
    add("Concentration", "Top 10 contracts, % of trades", round(traded["share_trades_pct"].head(10).sum(), 1),
        ", ".join(traded["code"].head(10)))
    add("Concentration", "Top 10 contracts, % of MWh", round(traded["share_mwh_pct"].head(10).sum(), 1))
    top = traded.head(10)
    add("Concentration", "Top 10 contracts, median % of 5-minute intervals with a trade",
        round(top["pct_intervals_traded"].median(), 1), "10:00-16:00, days listed")

    sec = "Book, top 10 contracts"
    add(sec, "Median % of 5-minute intervals with a book message", round(top["pct_intervals_book_msg"].median(), 1),
        "an observation to average, as the RBA paper's spread and depth do")
    add(sec, "Median % of 5-minute intervals with a two-sided quote", round(top["pct_intervals_two_sided"].median(), 1),
        "for at least part of the interval, carrying the last message forward")
    add(sec, "Median % of session with a two-sided quote", round(top["pct_session_two_sided"].median(), 1))
    tt = two[two["code"].isin(top["code"])]
    if tt["held"].sum():
        add(sec, "% of two-sided time at the minimum spread ($0.01)",
            round(100 * tt.loc[tt["steps"] <= 1, "held"].sum() / tt["held"].sum(), 1),
            "the RBA found bond futures spreads almost always at the minimum")
        add(sec, "Median spread, price steps of $0.01",
            wmedian(tt["steps"].to_numpy(float), tt["held"].to_numpy(float)), "time-weighted")
    if two["held"].sum():
        add("Book, all contracts", "% of two-sided time at the minimum spread ($0.01)",
            round(100 * two.loc[two["steps"] <= 1, "held"].sum() / two["held"].sum(), 1))
        add("Book, all contracts", "Median spread, price steps of $0.01",
            wmedian(two["steps"].to_numpy(float), two["held"].to_numpy(float)), "time-weighted")

    d = trades["direction"].fillna("")
    lots = trades["volume"]
    signed = lots[d != ""].sum()
    add("Direction", "Trades signed, %", round(100 * (d != "").mean(), 1), "all methods")
    add("Direction", "Buyer-initiated, % of signed lots", round(100 * lots[d == "buy"].sum() / signed, 1),
        "all methods")
    quote = trades["sign_method"] == "quote"
    qs = lots[quote].sum()
    add("Direction", "Trades at the bid or ask, %", round(100 * quote.mean(), 1),
        "sign_method = quote: the RBA paper's rule")
    add("Direction", "Buyer-initiated, % of lots at the bid or ask",
        round(100 * lots[quote & (d == "buy")].sum() / qs, 1) if qs else "")

    if tl is not None and len(tl):
        sec = "Exchange volume (tradelog futures)"
        f = tl[(tl["market"] == "futures") & (tl["type"] != "strip leg")]
        for t in ("on-screen", "block", "EFP"):
            add(sec, f"{t[0].upper() + t[1:]}, % of lots", round(100 * f.loc[f["type"] == t, "volume"].sum()
                                                              / f["volume"].sum(), 1), "strip legs left out")
            add(sec, f"{t[0].upper() + t[1:]}, % of MWh", round(100 * f.loc[f["type"] == t, "mwh"].sum()
                                                             / f["mwh"].sum(), 1), "strip legs left out")
        add(sec, "Tradelog on-screen lots", int(f.loc[f["type"] == "on-screen", "volume"].sum()),
            f"trades file: {int(trades['volume'].sum())} lots (the ticker's on-screen trades)")
        o = tl[tl["market"] == "options"]
        if len(o):
            add(sec, "Options in the tradelog, lots", int(o["volume"].sum()),
                ", ".join(f"{k} {int(v)}" for k, v in o.groupby("type")["volume"].sum().items()))
    if excluded is not None and len(excluded):
        add("Excluded ticker trades", "Total", len(excluded), "excluded_trades file")
        for reason, n in excluded["reason"].fillna("blank").value_counts().items():
            add("Excluded ticker trades", reason, int(n))
    return pd.DataFrame(rows)


# ==============================================================
# NOTES (the 'notes' sheet)
# ==============================================================

TABLE_NOTES = {
    "summary": "Headline figures for the sample. Days and data points are counted over the export, "
               "which leaves out days with use_day = no.",
    "monthly": "Averages per trading day, by calendar month.",
    "daily": "One row per trading day in the export.",
    "by_market": "On-screen trades by contract group and state. Groups combine load and contract "
                 "type, e.g. Base quarter, Cap quarter, Base Cal strip, Base month.",
    "by_market_pivot": "Share of all on-screen trades (%) by contract group and state.",
    "by_tenor": "On-screen trades by how far ahead the contract's delivery period is at the trade "
                "date: quarters for quarter contracts, months for months, years for strips. 0 is "
                "the period already under way (e.g. a Q4 contract traded in November).",
    "contracts": "One row per contract with any book message or trade. 'Listed' days are the exported "
                 "days from the first to the last day the contract appears. Book figures are "
                 "time-weighted over 10:00-16:00: a message holds until the contract's next one that day, "
                 "and before the first message of the day the book counts as empty.",
    "intraday": "Average per trading day in each 5-minute interval, 10:00-16:00 (the RBA paper's "
                "Figure 2 shows the same for bond futures). A trade at 16:00:00 is counted in 15:55.",
    "trade_size": "On-screen trades by number of lots.",
    "spread_steps": "Time with a two-sided quote, 10:00-16:00, by spread in minimum price steps "
                    "($0.01/MWh for all AU electricity futures). The RBA paper found bond futures spreads "
                    "almost always at the minimum step, which made spread uninformative there.",
    "spread_values": "The most common spreads ($/MWh) for the 10 most-traded contracts, by share of "
                     "their two-sided time.",
    "tradelog_types": "Every tradelog row for the exported days by market and trade type. Shares leave "
                      "out strip legs, which repeat part of a strip trade already counted under the "
                      "strip's own code. Only on-screen trades reach the order book.",
    "tradelog_groups": "Futures exchange volume by contract group: how much of each group trades on "
                       "screen rather than as blocks or EFPs (strip legs left out).",
    "tradelog_monthly": "Futures exchange volume by month, split by trade type (strip legs left out).",
}

COLUMN_NOTES = {
    "contracts": {
        "rank": "by on-screen trades",
        "group": "load and contract type",
        "days_listed": "exported days from first_day to last_day",
        "days_quoted": "days with at least one book message",
        "days_traded": "days with at least one on-screen trade",
        "pct_days_traded": "days_traded / days_listed",
        "trades_per_listed_day": "trades / days_listed",
        "share_trades_pct": "% of all on-screen trades",
        "cum_share_trades_pct": "running total of share_trades_pct, in rank order",
        "value": "price x MWh, $",
        "intervals_traded": "5-minute intervals (10:00-16:00) with at least one trade",
        "pct_intervals_traded": "intervals_traded / (days_listed x 72)",
        "pct_session_two_sided": "share of 10:00-16:00 on listed days with both a bid and an ask",
        "median_spread": "ask - bid, $/MWh, median over the time two-sided",
        "median_spread_pct": "spread as % of the midpoint, median over the time two-sided",
        "median_depth": "(bid_size + ask_size) / 2, lots, median over the time two-sided",
        "pct_intervals_book_msg": "5-minute intervals with at least one book message / (days_listed x 72)",
        "pct_intervals_two_sided": "5-minute intervals with a two-sided quote for at least part of the "
                                   "interval, each message holding until the next / (days_listed x 72)",
        "median_spread_steps": "median_spread in minimum price steps of $0.01",
        "pct_two_sided_at_min_spread": "share of the time two-sided with the spread at one step ($0.01) or less",
    },
    "tradelog_types": {
        "type": "on-screen (N), block (B or X), EFP (E), strip leg (Z)",
        "share_lots_pct": "% of the market's lots, strip legs left out",
        "share_mwh_pct": "% of the market's MWh, strip legs left out",
    },
    "intraday": {
        "interval": "start of the 5-minute interval",
        "pct_days_with_trade": "% of trading days with at least one trade in the interval",
        "share_of_trades_pct": "% of in-session trades",
    },
    "by_tenor": {
        "ahead": "quarters, months or years from the trade date to the delivery period",
        "share_of_group_trades_pct": "% of the group's trades",
        "share_of_all_trades_pct": "% of all on-screen trades",
    },
}


# ==============================================================
# CHARTS
# ==============================================================

def _style():
    plt.rcParams.update({
        "font.family": ["Arial", "Liberation Sans", "DejaVu Sans"], "font.size": 9,
        "axes.edgecolor": GRID, "axes.linewidth": 0.8, "axes.labelcolor": MUTED,
        "axes.spines.top": False, "axes.spines.right": False,
        "xtick.color": MUTED, "ytick.color": MUTED, "xtick.major.size": 0, "ytick.major.size": 0,
        "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6, "grid.linestyle": "-",
        "axes.axisbelow": True, "figure.facecolor": PAPER, "axes.facecolor": PAPER,
        "savefig.facecolor": PAPER, "text.color": INK,
    })
    logging.getLogger("matplotlib.font_manager").setLevel(logging.ERROR)


TOP_IN, BOTTOM_IN = 0.85, 0.45        # title band and source line, inches


def _axes(fig, left, bottom_in):
    """Axes filling the figure between the title band and bottom_in from the bottom."""
    h = fig.get_figheight()
    return fig.add_axes([left, bottom_in / h, 0.97 - left, 1 - (TOP_IN + bottom_in) / h])


def _titles(fig, title, subtitle):
    h = fig.get_figheight()
    fig.text(0.02, 1 - 0.18 / h, title, ha="left", va="top", fontsize=12, fontweight="bold", color=INK)
    fig.text(0.02, 1 - 0.45 / h, subtitle, ha="left", va="top", fontsize=9, color=MUTED)


def _save(fig, path, source):
    fig.text(0.02, 0.12 / fig.get_figheight(), source, ha="left", va="bottom", fontsize=7.5, color=MUTED)
    fig.savefig(path, dpi=200)
    plt.close(fig)


def _pct_fmt():
    return FuncFormatter(lambda v, _: f"{round(v, 6):g}%")


def chart_hbar(labels, values, path, title, subtitle, source, pct=True):
    n = len(labels)
    fig = plt.figure(figsize=(8, TOP_IN + 0.75 + 0.24 * n))
    ax = _axes(fig, 0.30, 0.75)
    y = np.arange(n)[::-1]
    ax.barh(y, values, height=0.72, color=MARK)
    ax.set_yticks(y)
    ax.set_yticklabels(labels, color=INK)
    ax.grid(axis="y", visible=False)
    ax.set_ylim(-0.6, n - 0.4)
    ax.xaxis.set_major_locator(MaxNLocator(6, steps=[1, 2, 2.5, 5, 10]))
    if pct:
        ax.xaxis.set_major_formatter(_pct_fmt())
    _titles(fig, title, subtitle)
    _save(fig, path, source)


def chart_vbar(labels, values, path, title, subtitle, source, pct=False, every=1, rotate=0):
    fig = plt.figure(figsize=(8, 4.5))
    ax = _axes(fig, 0.08, 1.0 if rotate else 0.75)
    x = np.arange(len(labels))
    ax.bar(x, values, width=0.75, color=MARK)
    ax.set_xticks(x[::every])
    ax.set_xticklabels(labels[::every], rotation=rotate, ha="right" if rotate else "center")
    ax.grid(axis="x", visible=False)
    ax.set_xlim(-0.6, len(labels) - 0.4)
    ax.yaxis.set_major_locator(MaxNLocator(5, steps=[1, 2, 2.5, 5, 10]))
    if pct:
        ax.yaxis.set_major_formatter(_pct_fmt())
    _titles(fig, title, subtitle)
    _save(fig, path, source)


def _month_label(ym):
    y, m = ym.split("-")
    return f"{calendar.month_abbr[int(m)]} {y[2:]}"


def make_charts(t, out_dir, tag, span):
    _style()
    src = f"ASX Energy ticker, on-screen trades, {span}."
    src_book = f"ASX Energy ticker, book messages, {span}."
    p = lambda name: os.path.join(out_dir, f"{name}_{tag}.png")   # noqa: E731
    written = []

    m = t["monthly"]
    chart_vbar([_month_label(x) for x in m["month"]], m["trades_per_day"], p("monthly"),
               "On-screen trades per day, by month", "Average number of trades per trading day",
               src, rotate=45)
    written.append("monthly")

    bm = t["by_market"].copy()
    bm["label"] = bm["group"] + ", " + bm["state"].fillna("")
    head = bm.head(TOP_MARKETS)
    labels, values = list(head["label"]), list(head["share_trades_pct"])
    rest = bm["share_trades_pct"].iloc[TOP_MARKETS:].sum()
    if rest > 0:
        labels.append(f"Other ({len(bm) - TOP_MARKETS})")
        values.append(rest)
    chart_hbar(labels, values, p("by_market"), "Where on-screen trading happens",
               "Share of on-screen trades, by contract group and state", src)
    written.append("by_market")

    c = t["contracts"]
    top = c[c["trades"] > 0].head(TOP_CONTRACTS)
    lab = list(top["code"])
    chart_hbar(lab, list(top["share_trades_pct"]), p("top_contracts"),
               f"The {len(top)} most-traded contracts", "Share of all on-screen trades", src)
    chart_hbar(lab, list(top["pct_intervals_traded"]), p("top_contracts_intervals"),
               f"How often the {len(top)} most-traded contracts trade",
               "Share of 5-minute intervals (10:00-16:00) with at least one on-screen trade", src)
    chart_hbar(lab, list(top["pct_intervals_book_msg"]), p("top_contracts_book_intervals"),
               f"How often the {len(top)} most-traded contracts' order book changes",
               "Share of 5-minute intervals (10:00-16:00) with at least one book message", src_book)
    chart_hbar(lab, list(top["pct_session_two_sided"]), p("top_contracts_two_sided"),
               f"How often the {len(top)} most-traded contracts have a two-sided quote",
               "Share of the 10:00-16:00 session with both a bid and an ask", src_book)
    written += ["top_contracts", "top_contracts_intervals", "top_contracts_book_intervals",
                "top_contracts_two_sided"]

    sp = t["spread_steps"]
    chart_vbar(list(sp["spread_steps"]), list(sp["top10_two_sided_time_pct"]), p("spread_steps"),
               "Bid-ask spreads of the 10 most-traded contracts, in price steps",
               "Share of two-sided time, 10:00-16:00, by spread in minimum steps of $0.01/MWh", src_book, pct=True)
    written.append("spread_steps")

    if "tradelog_groups" in t:
        g = t["tradelog_groups"].head(TOP_MARKETS)
        chart_hbar(list(g["group"]), list(g["onscreen_share_mwh_pct"]), p("onscreen_share"),
                   "How much exchange volume trades on screen",
                   "On-screen share of futures MWh by contract group, largest groups first "
                   "(rest: blocks and EFPs; strip legs left out)",
                   f"ASX Energy tradelog, futures, {span}.")
        written.append("onscreen_share")

    bt = t["by_tenor"]
    bq = bt[(bt["group"] == "Base quarter") & bt["ahead"].notna()].copy()
    if len(bq):
        bq["k"] = bq["ahead"].clip(lower=0, upper=TENOR_CAP).astype(int)
        s = bq.groupby("k")["share_of_group_trades_pct"].sum().reindex(range(TENOR_CAP + 1), fill_value=0)
        labels = ["current"] + [str(k) for k in range(1, TENOR_CAP)] + [f"{TENOR_CAP}+"]
        chart_vbar(labels, list(s), p("tenor_base_quarters"),
                   "Base quarter trades, by quarters ahead",
                   "Share of base quarter on-screen trades, by quarters from the trade date to delivery",
                   src, pct=True)
        written.append("tenor_base_quarters")

    iv = t["intraday"]
    chart_vbar(list(iv["interval"]), list(iv["trades_per_day"]), p("intraday"),
               "On-screen trades by time of day",
               "Average trades per trading day in each 5-minute interval, 10:00-16:00 Sydney",
               src, every=6)
    written.append("intraday")

    ts = t["trade_size"]
    chart_vbar(list(ts["lots_per_trade"]), list(ts["share_trades_pct"]), p("trade_size"),
               "Trade size", "Share of on-screen trades, by lots per trade", src, pct=True)
    written.append("trade_size")
    return written


# ==============================================================
# OUTPUT
# ==============================================================

def _tidy(df):
    """Whole numbers as integers; percentages and per-day figures to 2 dp, others to 4."""
    out = df.copy()
    for c in out.columns:
        col = out[c]
        if not pd.api.types.is_float_dtype(col):
            continue
        ratio = c.endswith("_pct") or "per_" in c or c.startswith("median_")
        vals = col.dropna()
        if c in ("mwh", "value") or (not ratio and (vals == vals.round()).all()):
            out[c] = col.round().astype("Int64")
        else:
            out[c] = col.round(2 if (c.endswith("_pct") or "per_" in c) else 4)
    return out


def write_xlsx(path, tables):
    with pd.ExcelWriter(path, engine="openpyxl") as xw:
        notes = []
        for name, df in tables.items():
            notes.append({"table": name, "column": "", "meaning": TABLE_NOTES.get(name, "")})
            for col, meaning in COLUMN_NOTES.get(name, {}).items():
                notes.append({"table": name, "column": col, "meaning": meaning})
        pd.DataFrame(notes).to_excel(xw, sheet_name="notes", index=False)
        for name, df in tables.items():
            df.to_excel(xw, sheet_name=name[:31], index=False)
        from openpyxl.styles import Font
        for ws in xw.book.worksheets:
            ws.freeze_panes = "A2"
            for cell in ws[1]:
                cell.font = Font(bold=True)
            for col in ws.columns:
                width = max(len(str(c.value)) if c.value is not None else 0 for c in list(col)[:200])
                ws.column_dimensions[col[0].column_letter].width = min(max(8, width + 2), 60)


def run_describe(root=ROOT, start=None, end=None):
    log = logging.getLogger(LOGGER)
    s = start.strftime("%Y-%m-%d") if start else None
    e = end.strftime("%Y-%m-%d") if end else None
    log.info("DESCRIBE: reading the export")
    trades, quotes, excluded, qa = load_data(root, s, e)
    days = sorted(set(trades["date"]) | set(quotes["date"]))
    tag = "all" if not (start or end) else f"{days[0].replace('-', '')}_{days[-1].replace('-', '')}"
    span = f"{datetime.strptime(days[0], '%Y-%m-%d'):%d %b %Y} to {datetime.strptime(days[-1], '%Y-%m-%d'):%d %b %Y}"
    log.info(f"DESCRIBE {len(days)} days, {days[0]} .. {days[-1]}: {len(trades):,} trades, "
             f"{len(quotes):,} book messages")

    trades = add_tenor(add_groups(trades))
    q = book_durations(quotes)
    two = two_sided_spans(q)
    tl = load_tradelog(root, days)
    daily = table_daily(trades, quotes)
    contracts = table_contracts(trades, q, two, days)
    top10 = list(contracts.loc[contracts["trades"] > 0, "code"].head(10))
    by_market = table_by_market(trades, len(days))
    tables = {
        "summary": table_summary(trades, quotes, excluded, qa, daily, contracts, days, two, tl),
        "monthly": table_monthly(daily),
        "daily": daily,
        "by_market": by_market,
        "by_market_pivot": table_by_market_pivot(by_market),
        "by_tenor": table_by_tenor(trades),
        "contracts": contracts,
        "intraday": table_intraday(trades, quotes, len(days)),
        "trade_size": table_trade_size(trades),
        "spread_steps": table_spread_steps(two, top10),
        "spread_values": table_spread_values(two, top10),
    }
    if tl is not None:
        tables.update(tradelog_types=table_tradelog_types(tl), tradelog_groups=table_tradelog_groups(tl),
                      tradelog_monthly=table_tradelog_monthly(tl))
    tables = {k: _tidy(v) for k, v in tables.items()}

    out_dir = os.path.join(root, "export", "describe")
    os.makedirs(out_dir, exist_ok=True)
    for name, df in tables.items():
        df.to_csv(os.path.join(out_dir, f"{name}_{tag}.csv"), index=False)
    xlsx = os.path.join(out_dir, f"describe_{tag}.xlsx")
    write_xlsx(xlsx, tables)
    charts = make_charts(tables, out_dir, tag, span)
    log.info(f"DESCRIBE wrote {len(tables)} tables (CSV and {os.path.basename(xlsx)}) and "
             f"{len(charts)} charts -> {out_dir}")
    for _, r in tables["summary"].iterrows():
        log.info(f"  {r['section']:<35} {r['figure']:<55} {r['value']}")
    return tables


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


def main(argv=None):
    p = argparse.ArgumentParser(description="Describe the exported ASX intraday dataset")
    p.add_argument("--root", default=ROOT, help="ticker_history folder (default: %(default)s)")
    p.add_argument("--start", type=_ymd, help="earliest date, yyyymmdd")
    p.add_argument("--end", type=_ymd, help="latest date, yyyymmdd")
    args = p.parse_args(argv)
    setup_logging(args.root, "liquidity.log")
    run_describe(args.root, args.start, args.end)


if __name__ == "__main__":
    main()

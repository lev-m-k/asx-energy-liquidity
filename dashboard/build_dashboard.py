"""
Build the ASX liquidity dashboard (dashboard.html) from the monthly liquidity tables.

This is the dashboard notebook turned into a script so the daily build can run it
unattended. The analysis code is unchanged; only the setup around it differs:
  - paths come from config.json (no mapped drive letters)
  - no browser tab, no IPython display - it just writes the files
  - writes meta.json next to dashboard.html, for the build's sanity checks

Run:  python build_dashboard.py                (latest date)
      python build_dashboard.py --as-of 2026-12-02
Output: OUTPUT_DIR (default <dashboard folder>/output)/dashboard.html, daily_scores.parquet (or .csv), meta.json
"""

import argparse
import json
import math
import os
import re
import sys
from datetime import datetime
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import requests
import urllib3

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "pipeline"))
from asx_config import DATA_DIR, OUTPUT_DIR, SSL_VERIFY  # noqa: E402

if SSL_VERIFY is False:
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# --- PATHS & SETTINGS (from the notebook's first cell) ---
ASX_DIR = DATA_DIR
OUT_DIR = OUTPUT_DIR            # dashboard\output on a PC; on the volume on Fly
TEMPLATE_HTML = (HERE / "template.html").read_text(encoding="utf-8")
EMBED_ECHARTS = True                         # True = single standalone HTML file

ROLL_WINDOW      = 5
SHORT_BASELINE   = 63
LONG_BASELINE    = 252
HISTORY_DAYS     = 65
THIN_TRADES_5D   = 10
MIN_BASELINE_OBS = 15
GS_PHANTOM_START = "2026-10-01"


# ==============================================================
# LOAD (notebook cell: load_daily_panel)
# ==============================================================

def _glob_posix(folder: Path, pattern: str = "*.csv") -> str | None:
    if folder.exists() and any(folder.glob(pattern)):
        return (folder / pattern).as_posix()
    return None

def load_daily_panel(asx_dir: Path, as_of: str | None = None):
    tables_dir = asx_dir / "liquidity" / "ticker_history" / "tables"
    clean_dir  = asx_dir / "liquidity" / "ticker_history" / "clean"
    settle_dir = asx_dir / "daily settlement"

    daily_glob     = _glob_posix(tables_dir / "daily")
    buckets_glob   = _glob_posix(tables_dir / "buckets")
    trades_glob    = _glob_posix(tables_dir / "trades")
    offscreen_glob = _glob_posix(tables_dir / "offscreen")
    contracts_csv  = tables_dir / "contracts.csv"
    qa_csv         = clean_dir / "daily_qa.csv"

    if not daily_glob:
        raise FileNotFoundError(f"No monthly CSVs found in {tables_dir / 'daily'}")

    con = duckdb.connect()
    d_filt   = f"AND CAST(date AS DATE) <= DATE '{as_of}'" if as_of else ""
    d_filt_t = f"AND CAST(t.date AS DATE) <= DATE '{as_of}'" if as_of else ""

    # 1) Daily microstructure table
    con.execute(f"""
        CREATE OR REPLACE VIEW v_daily AS
        SELECT
            CAST(date AS DATE) AS date,
            code, "group", state, tenor,
            TRY_CAST(ahead AS INTEGER) AS ahead,
            TRY_CAST(two_sided_pct AS DOUBLE) AS two_sided_pct,
            TRY_CAST(one_sided_pct AS DOUBLE) AS one_sided_pct,
            TRY_CAST(spread_timewtd AS DOUBLE) AS spread_timewtd,
            TRY_CAST(spread_pct_timewtd AS DOUBLE) AS spread_pct_timewtd,
            TRY_CAST(depth_timewtd AS DOUBLE) AS depth_timewtd,
            TRY_CAST(bid_depth_timewtd AS DOUBLE) AS bid_depth_timewtd,
            TRY_CAST(ask_depth_timewtd AS DOUBLE) AS ask_depth_timewtd,
            TRY_CAST(quotes AS BIGINT) AS quotes,
            TRY_CAST(trades AS BIGINT) AS trades,
            TRY_CAST(lots AS DOUBLE) AS lots,
            TRY_CAST(mwh AS DOUBLE) AS mwh,
            TRY_CAST(buy_mwh AS DOUBLE) AS buy_mwh,
            TRY_CAST(sell_mwh AS DOUBLE) AS sell_mwh,
            TRY_CAST(vwap AS DOUBLE) AS vwap,
            TRY_CAST(mid_1600 AS DOUBLE) AS mid_1600,
            TRY_CAST(settle AS DOUBLE) AS settle,
            TRY_CAST(eod_volume AS DOUBLE) AS eod_volume,
            TRY_CAST(open_interest AS DOUBLE) AS open_interest
        FROM read_csv_auto('{daily_glob}', union_by_name=true)
        WHERE 1=1 {d_filt}
    """)

    # 2) 5-min bucket activity, quote update share & realised volatility
    if buckets_glob:
        con.execute(f"""
            CREATE OR REPLACE VIEW v_bucket_daily AS
            WITH b AS (
                SELECT
                    CAST(date AS DATE) AS date,
                    code, bucket_start,
                    TRY_CAST(trades AS BIGINT) AS trades,
                    TRY_CAST(quotes AS BIGINT) AS quotes,
                    TRY_CAST(mid AS DOUBLE) AS mid,
                    LAG(TRY_CAST(mid AS DOUBLE)) OVER (
                        PARTITION BY code, CAST(date AS DATE) ORDER BY bucket_start
                    ) AS prev_mid
                FROM read_csv_auto('{buckets_glob}', union_by_name=true)
                WHERE 1=1 {d_filt}
            )
            SELECT
                date, code,
                100.0 * AVG(CASE WHEN trades > 0 THEN 1.0 ELSE 0.0 END) AS active_bucket_pct,
                100.0 * AVG(CASE WHEN quotes > 0 THEN 1.0 ELSE 0.0 END) AS update_bucket_pct,
                STDDEV_SAMP(CASE WHEN mid > 0 AND prev_mid > 0 THEN LN(mid / prev_mid) END)
                    * SQRT(72.0) * 100.0 AS rv_5m_pct
            FROM b
            GROUP BY date, code
        """)
    else:
        con.execute("""
            CREATE OR REPLACE VIEW v_bucket_daily AS
            SELECT NULL::DATE AS date, NULL::VARCHAR AS code,
                   NULL::DOUBLE AS active_bucket_pct, NULL::DOUBLE AS update_bucket_pct,
                   NULL::DOUBLE AS rv_5m_pct WHERE FALSE
        """)

    # 3) Trade-level effective spread, 30m price impact & session wait times
    if trades_glob:
        con.execute(f"""
            CREATE OR REPLACE VIEW v_trade_events AS
            WITH trading_days AS (
                SELECT date, DENSE_RANK() OVER (ORDER BY date) - 1 AS day_idx
                FROM (SELECT DISTINCT date FROM v_daily)
            ),
            raw_t AS (
                SELECT
                    CAST(t.date AS DATE) AS date,
                    t.time, t.code,
                    TRY_CAST(t.price AS DOUBLE) AS price,
                    TRY_CAST(t.mwh AS DOUBLE) AS mwh,
                    t.direction, t.sign_tier,
                    TRY_CAST(t.mid_before AS DOUBLE) AS mid_before,
                    TRY_CAST(t.mid_30m AS DOUBLE) AS mid_30m,
                    td.day_idx * 21600.0 + LEAST(GREATEST(
                        TRY_CAST(SUBSTR(CAST(t.time AS VARCHAR), 1, 2) AS INTEGER) * 3600 +
                        TRY_CAST(SUBSTR(CAST(t.time AS VARCHAR), 4, 2) AS INTEGER) * 60 +
                        TRY_CAST(SUBSTR(CAST(t.time AS VARCHAR), 7, 2) AS INTEGER) - 36000,
                        0), 21600) AS cum_session_sec
                FROM read_csv_auto('{trades_glob}', union_by_name=true) t
                JOIN trading_days td ON CAST(t.date AS DATE) = td.date
                WHERE 1=1 {d_filt_t}
            )
            SELECT
                *,
                (cum_session_sec - LAG(cum_session_sec) OVER (
                    PARTITION BY code ORDER BY cum_session_sec, time
                )) / 60.0 AS wait_min,
                CASE WHEN direction = 'buy' THEN 1.0
                     WHEN direction = 'sell' THEN -1.0
                     ELSE 0.0 END AS q_sign
            FROM raw_t
        """)
        con.execute("""
            CREATE OR REPLACE VIEW v_trade_daily AS
            SELECT
                date, code,
                MEDIAN(wait_min) AS median_wait_min,
                SUM(CASE WHEN mid_before > 0 AND mwh > 0
                         THEN mwh * 20000.0 * ABS(price - mid_before) / mid_before END)
                    / NULLIF(SUM(CASE WHEN mid_before > 0 AND mwh > 0 THEN mwh END), 0) AS eff_spread_bps,
                SUM(CASE WHEN mid_before > 0 AND mid_30m > 0 AND mwh > 0
                              AND sign_tier IN ('quote', 'visible') AND q_sign <> 0
                         THEN mwh * 20000.0 * q_sign * (mid_30m - mid_before) / mid_before END)
                    / NULLIF(SUM(CASE WHEN mid_before > 0 AND mid_30m > 0 AND mwh > 0
                                           AND sign_tier IN ('quote', 'visible') AND q_sign <> 0
                                      THEN mwh END), 0) AS price_impact_30m_bps
            FROM v_trade_events
            GROUP BY date, code
        """)
    else:
        con.execute("""
            CREATE OR REPLACE VIEW v_trade_daily AS
            SELECT NULL::DATE AS date, NULL::VARCHAR AS code,
                   NULL::DOUBLE AS median_wait_min, NULL::DOUBLE AS eff_spread_bps,
                   NULL::DOUBLE AS price_impact_30m_bps WHERE FALSE
        """)

    # 4) Off-screen Block & EFP volume and screen-mid gap
    if offscreen_glob:
        con.execute(f"""
            CREATE OR REPLACE VIEW v_offscreen_daily AS
            SELECT
                CAST(date AS DATE) AS date,
                code,
                SUM(CASE WHEN type = 'block' THEN COALESCE(TRY_CAST(mwh AS DOUBLE), 0) ELSE 0 END) AS block_mwh,
                SUM(CASE WHEN type = 'EFP'   THEN COALESCE(TRY_CAST(mwh AS DOUBLE), 0) ELSE 0 END) AS efp_mwh,
                SUM(CASE WHEN TRY_CAST(mid AS DOUBLE) > 0 AND TRY_CAST(mwh AS DOUBLE) > 0
                         THEN TRY_CAST(mwh AS DOUBLE) * 10000.0
                              * ABS(TRY_CAST(price AS DOUBLE) - TRY_CAST(mid AS DOUBLE))
                              / TRY_CAST(mid AS DOUBLE) END)
                    / NULLIF(SUM(CASE WHEN TRY_CAST(mid AS DOUBLE) > 0 AND TRY_CAST(mwh AS DOUBLE) > 0
                                      THEN TRY_CAST(mwh AS DOUBLE) END), 0) AS offscreen_gap_bps
            FROM read_csv_auto('{offscreen_glob}', union_by_name=true)
            WHERE 1=1 {d_filt}
            GROUP BY date, code
        """)
    else:
        con.execute("""
            CREATE OR REPLACE VIEW v_offscreen_daily AS
            SELECT NULL::DATE AS date, NULL::VARCHAR AS code,
                   0.0 AS block_mwh, 0.0 AS efp_mwh, NULL::DOUBLE AS offscreen_gap_bps WHERE FALSE
        """)

    # 5) Combine everything
    contracts_sql = (
        f"SELECT code, hours, period, year FROM read_csv_auto('{contracts_csv.as_posix()}', union_by_name=true)"
        if contracts_csv.exists()
        else "SELECT NULL::VARCHAR AS code, NULL::DOUBLE AS hours, NULL::VARCHAR AS period, NULL::INTEGER AS year WHERE FALSE"
    )
    df = con.execute(f"""
        SELECT
            d.*,
            TRY_CAST(c.hours AS DOUBLE) AS hours,
            c.period,
            TRY_CAST(c.year AS INTEGER) AS year,
            b.active_bucket_pct, b.update_bucket_pct, b.rv_5m_pct,
            t.median_wait_min, t.eff_spread_bps, t.price_impact_30m_bps,
            COALESCE(o.block_mwh, 0.0) AS block_mwh,
            COALESCE(o.efp_mwh, 0.0) AS efp_mwh,
            o.offscreen_gap_bps
        FROM v_daily d
        LEFT JOIN ({contracts_sql}) c ON d.code = c.code
        LEFT JOIN v_bucket_daily b ON d.date = b.date AND d.code = b.code
        LEFT JOIN v_trade_daily t ON d.date = t.date AND d.code = t.code
        LEFT JOIN v_offscreen_daily o ON d.date = o.date AND d.code = o.code
        ORDER BY d.code, d.date
    """).df()

    # Exact 5-day median wait across trade events
    wait_5d_map = {}
    if trades_glob and not df.empty:
        last_5_dates = sorted(pd.to_datetime(df["date"]).unique())[-ROLL_WINDOW:]
        d_min_str = pd.Timestamp(last_5_dates[0]).strftime("%Y-%m-%d")
        w5 = con.execute(f"""
            SELECT code, MEDIAN(wait_min) AS wait_5d_min
            FROM v_trade_events
            WHERE date >= DATE '{d_min_str}' AND wait_min IS NOT NULL
            GROUP BY code
        """).df()
        wait_5d_map = dict(zip(w5["code"], w5["wait_5d_min"]))

    # 6) Optional long-history settlement CSVs for quiet-day fill + multi-year OI baselines
    oi_history = pd.DataFrame()
    settle_files = [
        settle_dir / "quarterly base futures caps daily settlement.csv",
        settle_dir / "yearly base futures caps daily settlement.csv",
    ]
    parts = []
    for sf in settle_files:
        if sf.exists():
            s_df = con.execute(f"""
                WITH raw_s AS (
                    SELECT
                        COALESCE(
                            TRY_CAST(date AS DATE),
                            TRY_STRPTIME(CAST(date AS VARCHAR), '%d/%m/%Y')::DATE
                        ) AS date,
                        REGEXP_REPLACE(UPPER(TRIM(CAST(contract AS VARCHAR))), 'F$', '') AS code,
                        TRY_CAST(settle AS DOUBLE) AS settle_eod,
                        TRY_CAST(volume AS DOUBLE) AS vol_eod,
                        TRY_CAST(openint AS DOUBLE) AS oi_eod
                    FROM read_csv_auto('{sf.as_posix()}', union_by_name=true, all_varchar=true)
                )
                SELECT * FROM raw_s
                WHERE date IS NOT NULL AND settle_eod IS NOT NULL {d_filt}
            """).df()
            parts.append(s_df)
    if parts:
        oi_history = pd.concat(parts, ignore_index=True).drop_duplicates(["date", "code"], keep="last")

    # Latest QA status row
    qa_info = {"use_day": "yes", "issues": "", "events": "", "close_match_pct": None, "pct_at_quote": None}
    if qa_csv.exists():
        qa_df = pd.read_csv(qa_csv, dtype=str)
        if not qa_df.empty:
            qa_df["date_iso"] = qa_df["date"].str.slice(0, 4) + "-" + qa_df["date"].str.slice(4, 6) + "-" + qa_df["date"].str.slice(6, 8)
            if as_of:
                qa_df = qa_df[qa_df["date_iso"] <= as_of]
            if not qa_df.empty:
                last_qa = qa_df.sort_values("date_iso").iloc[-1]
                qa_info = {
                    "date": last_qa["date_iso"],
                    "use_day": last_qa.get("use_day", "yes"),
                    "issues": last_qa.get("issues", "") or "",
                    "events": last_qa.get("events", "") or "",
                    "close_match_pct": pd.to_numeric(last_qa.get("close_match_pct"), errors="coerce"),
                    "pct_at_quote": pd.to_numeric(last_qa.get("pct_at_quote"), errors="coerce"),
                }

    con.close()
    return df, oi_history, wait_5d_map, qa_info


# ==============================================================
# SCORE (notebook cell: enrich_and_score)
# ==============================================================

QUARTER_END_MONTH = {"H": 3, "M": 6, "U": 9, "Z": 12}
STATE_MAP = {"N": "NSW", "V": "VIC", "Q": "QLD", "S": "SA"}

def _parse_contract_expiry(code):
    c = re.sub(r"F$", "", str(code or "").strip().upper())
    m = re.match(r"^([A-Z])([A-Z])([A-Z])(\d{4})$", c)
    if not m:
        return None, None, None, pd.NaT
    load_c, loc_c, per_c, yr_s = m.groups()
    yr = int(yr_s)
    state = STATE_MAP.get(loc_c)
    if load_c in ("B", "P", "M", "N", "G") and per_c in QUARTER_END_MONTH:
        ltd = pd.Timestamp(year=yr, month=QUARTER_END_MONTH[per_c], day=1) + pd.offsets.MonthEnd(0)
        return state, load_c, per_c, ltd
    if load_c in ("H", "D", "J", "L", "R") and per_c in ("Z", "M"):
        ltd = pd.Timestamp(year=yr, month=12 if per_c == "Z" else 6, day=31 if per_c == "Z" else 30)
        return state, load_c, per_c, ltd
    return state, load_c, per_c, pd.NaT

def _rolling_pct_rank(values: np.ndarray, window: int, min_obs: int = MIN_BASELINE_OBS) -> np.ndarray:
    n = len(values)
    out = np.full(n, np.nan, dtype=float)
    for i in range(n):
        v = values[i]
        if not np.isfinite(v):
            continue
        w = values[max(0, i - window + 1):i + 1]
        w = w[np.isfinite(w)]
        if len(w) < min_obs:
            continue
        less = np.sum(w < v)
        equal = np.sum(w == v)
        out[i] = 10.0 * (less + 0.5 * (equal - 1)) / max(len(w) - 1, 1)
    return out

def enrich_and_score(df: pd.DataFrame, oi_hist: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["date"] = pd.to_datetime(df["date"])

    # Recover zero-quote sessions from settlement history so 5d deltas stay continuous
    if not oi_hist.empty:
        oh = oi_hist.copy()
        oh["date"] = pd.to_datetime(oh["date"])
        min_d, max_d = df["date"].min(), df["date"].max()
        known_codes = set(df["code"].unique())
        spine = oh[(oh["date"] >= min_d) & (oh["date"] <= max_d) & (oh["code"].isin(known_codes))]
        meta_cols = ["code", "group", "state", "hours", "period", "year"]
        code_meta = df.dropna(subset=["group"]).drop_duplicates("code")[meta_cols]

        df = pd.merge(spine, df, on=["date", "code"], how="outer")
        df["settle"]        = df["settle"].fillna(df["settle_eod"])
        df["open_interest"] = df["open_interest"].fillna(df["oi_eod"])
        df["eod_volume"]    = df["eod_volume"].fillna(df["vol_eod"])
        df = df.drop(columns=["settle_eod", "oi_eod", "vol_eod"])

        df = df.merge(code_meta, on="code", how="left", suffixes=("", "_m"))
        for col in ["group", "state", "hours", "period", "year"]:
            df[col] = df[col].fillna(df[f"{col}_m"])
            df = df.drop(columns=[f"{col}_m"])

        df = df.sort_values(["code", "date"]).reset_index(drop=True)
        for col in ["tenor", "ahead"]:
            df[col] = df.groupby("code")[col].ffill().bfill()

        for zcol in ["two_sided_pct", "one_sided_pct", "quotes", "trades", "lots",
                     "mwh", "buy_mwh", "sell_mwh", "active_bucket_pct",
                     "update_bucket_pct", "block_mwh", "efp_mwh"]:
            df[zcol] = df[zcol].fillna(0.0)
    else:
        df = df.sort_values(["code", "date"]).reset_index(drop=True)

    parsed = df["code"].map(_parse_contract_expiry)
    df["ltd"] = pd.to_datetime([p[3] for p in parsed], errors="coerce")
    df["dte"] = (df["ltd"] - df["date"]).dt.days

    g = df.groupby("code", sort=False)
    df["trades_5d"]    = g["trades"].transform(lambda s: s.rolling(ROLL_WINDOW, min_periods=1).sum())
    df["mwh_5d"]       = g["mwh"].transform(lambda s: s.rolling(ROLL_WINDOW, min_periods=1).sum())
    df["buy_mwh_5d"]   = g["buy_mwh"].transform(lambda s: s.rolling(ROLL_WINDOW, min_periods=1).sum())
    df["sell_mwh_5d"]  = g["sell_mwh"].transform(lambda s: s.rolling(ROLL_WINDOW, min_periods=1).sum())
    df["block_mwh_5d"] = g["block_mwh"].transform(lambda s: s.rolling(ROLL_WINDOW, min_periods=1).sum())
    df["efp_mwh_5d"]   = g["efp_mwh"].transform(lambda s: s.rolling(ROLL_WINDOW, min_periods=1).sum())

    # Total 5-day cleared volume in MW (1 ASX lot = 1 MW; fallback to total MWh / contract hours)
    eod_vol_5d = g["eod_volume"].transform(lambda s: s.fillna(0.0).rolling(ROLL_WINDOW, min_periods=1).sum())
    tot_vol_5d = df["mwh_5d"] + df["block_mwh_5d"] + df["efp_mwh_5d"]
    fallback_mw = np.where(df["hours"] > 0, tot_vol_5d / df["hours"], 0.0)
    df["vol_mw_5d"] = np.where(eod_vol_5d > 0, eod_vol_5d, fallback_mw)

    df["active_bkt_5d"] = g["active_bucket_pct"].transform(lambda s: s.rolling(ROLL_WINDOW, min_periods=1).mean())
    df["update_bkt_5d"] = g["update_bucket_pct"].transform(lambda s: s.rolling(ROLL_WINDOW, min_periods=1).mean())
    df["rv_5m_5d"]      = g["rv_5m_pct"].transform(lambda s: s.rolling(ROLL_WINDOW, min_periods=1).mean())
    df["two_sided_5d"]  = g["two_sided_pct"].transform(lambda s: s.rolling(ROLL_WINDOW, min_periods=1).mean())
    df["spread_tw_5d"]  = g["spread_timewtd"].transform(lambda s: s.rolling(ROLL_WINDOW, min_periods=1).mean())
    df["spread_pct_5d"] = g["spread_pct_timewtd"].transform(lambda s: s.rolling(ROLL_WINDOW, min_periods=1).mean())
    df["depth_tw_5d"]   = g["depth_timewtd"].transform(lambda s: s.rolling(ROLL_WINDOW, min_periods=1).mean())

    df["chg_5d"]            = df["settle"] - g["settle"].shift(ROLL_WINDOW)
    df["chg_5d_pct"]        = 100.0 * df["chg_5d"] / g["settle"].shift(ROLL_WINDOW).replace(0, np.nan)
    df["doi_5d"]            = df["open_interest"] - g["open_interest"].shift(ROLL_WINDOW)
    df["doi_5d_notional_m"] = df["doi_5d"] * df["settle"] * df["hours"] / 1e6

    signed_tot = df["buy_mwh_5d"] + df["sell_mwh_5d"]
    df["net_flow_mwh_5d"]   = df["buy_mwh_5d"] - df["sell_mwh_5d"]
    df["flow_skew_5d"]      = np.where(signed_tot > 0, df["net_flow_mwh_5d"] / signed_tot, np.nan)
    df["onscreen_share_5d"] = np.where(tot_vol_5d > 0, 100.0 * df["mwh_5d"] / tot_vol_5d, np.nan)
    df["neg_log_depth_5d"]  = np.where(df["depth_tw_5d"] > 0, -np.log(df["depth_tw_5d"]), np.nan)

    # Tenor-matched rolling 0-10 empirical percentile ranks
    df = df.sort_values(["state", "group", "ahead", "date", "code"]).reset_index(drop=True)
    for c in ["sc_active", "sc_mwh", "sc_flow", "sc_spread", "sc_inv_depth", "sc_update", "sc_rv"]:
        df[c] = np.nan

    for _, idx in df.groupby(["state", "group", "ahead"], sort=False, dropna=False).groups.items():
        pos = np.asarray(idx)
        df.loc[pos, "sc_active"]    = _rolling_pct_rank(df.loc[pos, "active_bkt_5d"].to_numpy(float), SHORT_BASELINE)
        df.loc[pos, "sc_mwh"]       = _rolling_pct_rank(df.loc[pos, "mwh_5d"].to_numpy(float), SHORT_BASELINE)
        df.loc[pos, "sc_flow"]      = _rolling_pct_rank(df.loc[pos, "flow_skew_5d"].to_numpy(float), LONG_BASELINE)
        df.loc[pos, "sc_spread"]    = _rolling_pct_rank(df.loc[pos, "spread_pct_5d"].to_numpy(float), SHORT_BASELINE)
        df.loc[pos, "sc_inv_depth"] = _rolling_pct_rank(df.loc[pos, "neg_log_depth_5d"].to_numpy(float), SHORT_BASELINE)
        df.loc[pos, "sc_update"]    = _rolling_pct_rank(df.loc[pos, "update_bkt_5d"].to_numpy(float), LONG_BASELINE)
        df.loc[pos, "sc_rv"]        = _rolling_pct_rank(df.loc[pos, "rv_5m_5d"].to_numpy(float), LONG_BASELINE)

    df["activity_score"] = df[["sc_active", "sc_mwh"]].mean(axis=1)
    df["flow_score"]     = df["sc_flow"]
    df["stress_score"]   = df[["sc_spread", "sc_inv_depth"]].mean(axis=1)
    df["velocity_score"] = df[["sc_update", "sc_rv"]].mean(axis=1)

    return df


# ==============================================================
# PAYLOAD (notebook cell: build_payload)
# ==============================================================

def _clean_json(obj):
    if isinstance(obj, dict): return {k: _clean_json(v) for k, v in obj.items()}
    if isinstance(obj, list): return [_clean_json(v) for v in obj]
    if isinstance(obj, (np.integer,)): return int(obj)
    if isinstance(obj, (np.floating, float)):
        return None if (math.isnan(obj) or math.isinf(obj)) else round(float(obj), 4)
    if isinstance(obj, (np.bool_,)): return bool(obj)
    if pd.isna(obj): return None
    return obj

def _label_intensity(s):
    if s is None or pd.isna(s): return "Insufficient data"
    return "Very low" if s < 2 else "Below normal" if s < 4 else "Moderate" if s < 6 else "Elevated" if s < 8 else "Extreme"

def _label_flow(s):
    if s is None or pd.isna(s): return "No signed flow"
    return "Extreme selling" if s < 2 else "Slightly selling" if s < 4 else "Balanced flow" if s <= 6 else "Slightly buying" if s <= 8 else "Extreme buying"

def _label_stress(s):
    if s is None or pd.isna(s): return "Insufficient data"
    return "Tight and deep" if s < 2.5 else "Normal book" if s < 5 else "Widening" if s < 7 else "Stressed" if s < 8.5 else "Acute stress"

def _regime_badge(r):
    if r["trades_5d"] < THIN_TRADES_5D:
        return {"label": "Thin / low activity", "tone": "muted",
                "detail": f"Only {int(r['trades_5d'])} on-screen trades in 5d; relative scores muted"}
    act, str_, vel, pres = r["activity_score"], r["stress_score"], r["velocity_score"], r["two_sided_5d"]
    if pd.notna(str_) and str_ >= 7.0 and (str_ >= 8.0 or (pd.notna(pres) and pres < 55)):
        return {"label": "Acute liquidity stress", "tone": "danger",
                "detail": "Wide spreads and thinner depth alongside elevated volatility"}
    if pd.notna(act) and act >= 6.5 and (pd.isna(str_) or str_ < 7.0):
        return {"label": "Active price discovery", "tone": "info",
                "detail": "Elevated immediacy demand with book resilience holding up"}
    if pd.notna(vel) and vel >= 6.5 and (pd.isna(act) or act < 4.5):
        return {"label": "Consensus repricing", "tone": "warn",
                "detail": "Heavy quote updates with subdued on-screen trading"}
    return {"label": "Normal / balanced", "tone": "ok",
            "detail": "Immediacy demand and book supply within typical tenor bounds"}

def _full_sample_pct_rank(arr: np.ndarray, min_obs: int = MIN_BASELINE_OBS) -> np.ndarray:
    """Fixed-baseline empirical percentile rank (0-10) across the entire available series."""
    out = np.full(len(arr), np.nan, dtype=float)
    mask = np.isfinite(arr)
    valid = np.sort(arr[mask])
    n = len(valid)
    if n < min_obs:
        return out
    vals = arr[mask]
    left = np.searchsorted(valid, vals, side="left")
    right = np.searchsorted(valid, vals, side="right")
    out[mask] = 10.0 * (left + 0.5 * (right - left - 1)) / max(n - 1, 1)
    return out

def build_continuous_series(df: pd.DataFrame) -> dict:
    """Build continuous rolling Q+1 and Q+2 physical series + fixed full-sample stress index."""
    out = {}
    grp_str = df["group"].fillna("").astype(str)
    is_q = df["period"].isin(["Q1", "Q2", "Q3", "Q4"]) | grp_str.str.contains("quarter", case=False, na=False)
    prod_masks = {
        "base": is_q & grp_str.str.contains("base", case=False, na=False) & ~grp_str.str.contains("cap|peak", case=False, na=False),
        "cap":  is_q & grp_str.str.contains("cap", case=False, na=False),
    }

    for prod_key, pmask in prod_masks.items():
        for ahead in (1, 2):
            sub = df[pmask & (df["ahead"] == ahead)].sort_values(["date", "state", "code"])
            if sub.empty:
                continue
            sub = sub.drop_duplicates(["date", "state"], keep="last")
            all_dates = sorted(sub["date"].unique())
            dates_iso = [pd.Timestamp(d).strftime("%Y-%m-%d") for d in all_dates]
            states_dict = {}

            for st in ("NSW", "QLD", "VIC", "SA"):
                st_df = sub[sub["state"] == st].set_index("date").reindex(all_dates)
                present = st_df["code"].notna().to_numpy()

                ev  = st_df["eod_volume"].fillna(0.0).to_numpy(float)
                mwh = st_df["mwh"].fillna(0.0).to_numpy(float)
                blk = st_df["block_mwh"].fillna(0.0).to_numpy(float)
                efp = st_df["efp_mwh"].fillna(0.0).to_numpy(float)
                hrs = st_df["hours"].fillna(0.0).to_numpy(float)
                off_raw = blk + efp
                tot_raw = mwh + off_raw

                vol_mw  = np.where(present, np.where(ev > 0, ev, np.where(hrs > 0, tot_raw / hrs, 0.0)), np.nan)
                off_mwh = np.where(present, off_raw, np.nan)
                tot_mwh = np.where(present, tot_raw, np.nan)

                # Fixed full-sample liquidity stress (5d % spread & inverse depth, gated on 5% two-sided book)
                ts5  = st_df["two_sided_5d"].fillna(0.0).to_numpy(float)
                sp5  = np.where(ts5 >= 5.0, st_df["spread_pct_5d"].to_numpy(float), np.nan)
                nld5 = np.where(ts5 >= 5.0, st_df["neg_log_depth_5d"].to_numpy(float), np.nan)
                r_sp = _full_sample_pct_rank(sp5)
                r_dp = _full_sample_pct_rank(nld5)
                fixed_stress = np.where(
                    np.isfinite(r_sp) & np.isfinite(r_dp),
                    0.5 * (r_sp + r_dp),
                    np.where(np.isfinite(r_sp), r_sp, r_dp),
                )

                states_dict[st] = {
                    "code":         [None if pd.isna(x) else str(x) for x in st_df["code"]],
                    "spread":       st_df["spread_timewtd"].tolist(),
                    "spread_pct":   st_df["spread_pct_timewtd"].tolist(),
                    "depth":        st_df["depth_timewtd"].tolist(),
                    "two_sided":    st_df["two_sided_pct"].tolist(),
                    "oi":           st_df["open_interest"].tolist(),
                    "vol_mw":       vol_mw.tolist(),
                    "off_mwh":      off_mwh.tolist(),
                    "tot_mwh":      tot_mwh.tolist(),
                    "spread_5d":    st_df["spread_tw_5d"].tolist(),
                    "depth_5d":     st_df["depth_tw_5d"].tolist(),
                    "fixed_stress": fixed_stress.tolist(),
                }
            out[f"{prod_key}_{ahead}"] = {"dates": dates_iso, "states": states_dict}
    return out

def build_payload(df, wait_map, qa):
    latest_date = df["date"].max()
    latest = df[df["date"] == latest_date].copy()
    active = latest[
        (latest["open_interest"].fillna(0) > 0)
        | (latest["trades_5d"].fillna(0) > 0)
        | (latest["two_sided_5d"].fillna(0) > 0)
    ].sort_values(["state", "group", "ahead", "code"]).reset_index(drop=True)

    all_dates = sorted(df["date"].unique())
    cutoff = all_dates[-min(HISTORY_DAYS, len(all_dates))]   # works with short histories too
    hist_by_code = {c: g for c, g in df[df["date"] >= cutoff].sort_values(["code", "date"]).groupby("code", sort=False)}

    records = []
    for _, r in active.iterrows():
        code = r["code"]
        h = hist_by_code.get(code)
        records.append({
            "code": code, "state": r["state"], "group": r["group"], "tenor": r["tenor"],
            "ahead": int(r["ahead"]) if pd.notna(r["ahead"]) else 99,
            "period": r["period"], "year": int(r["year"]) if pd.notna(r["year"]) else None,
            "dte": int(r["dte"]) if pd.notna(r["dte"]) else None,
            "is_thin": bool(r["trades_5d"] < THIN_TRADES_5D),
            "regime": _regime_badge(r),
            "scores": {
                "activity": r["activity_score"], "activity_label": _label_intensity(r["activity_score"]),
                "flow": r["flow_score"],         "flow_label": _label_flow(r["flow_score"]),
                "stress": r["stress_score"],     "stress_label": _label_stress(r["stress_score"]),
                "velocity": r["velocity_score"], "velocity_label": _label_intensity(r["velocity_score"]),
            },
            "kpis": {
                "settle": r["settle"], "chg_5d": r["chg_5d"], "chg_5d_pct": r["chg_5d_pct"],
                "open_interest": r["open_interest"], "doi_5d": r["doi_5d"], "doi_5d_notional_m": r["doi_5d_notional_m"],
                "trades_5d": int(r["trades_5d"]), "vol_mw_5d": r["vol_mw_5d"],
                "mwh_5d": r["mwh_5d"], "net_flow_mwh_5d": r["net_flow_mwh_5d"],
                "block_mwh_5d": r["block_mwh_5d"], "efp_mwh_5d": r["efp_mwh_5d"],
                "onscreen_share_5d": r["onscreen_share_5d"],
                "median_wait_min": wait_map.get(code, r["median_wait_min"]),
                "two_sided_5d": r["two_sided_5d"], "spread_tw_5d": r["spread_tw_5d"],
                "spread_pct_5d": r["spread_pct_5d"], "depth_tw_5d": r["depth_tw_5d"],
                "active_bkt_5d": r["active_bkt_5d"], "update_bkt_5d": r["update_bkt_5d"],
            },
            "history": {
                "dates":    [d.strftime("%Y-%m-%d") for d in h["date"]] if h is not None else [],
                "settle":   h["settle"].tolist()         if h is not None else [],
                "oi":       h["open_interest"].tolist()  if h is not None else [],
                "spread":   h["spread_timewtd"].tolist() if h is not None else [],
                "trades":   h["trades"].tolist()         if h is not None else [],
                "stress":   h["stress_score"].tolist()   if h is not None else [],
                "activity": h["activity_score"].tolist() if h is not None else [],
                "flow":     h["flow_score"].tolist()     if h is not None else [],
                "velocity": h["velocity_score"].tolist() if h is not None else [],
            },
        })
    return _clean_json({
        "meta": {
            "as_of": latest_date.strftime("%Y-%m-%d"),
            "built_at": datetime.now().strftime("%Y-%m-%d %H:%M"),
            "min_date": df["date"].min().strftime("%Y-%m-%d"),
            "n_contracts": len(records),
            "thin_threshold": THIN_TRADES_5D,
            "qa": qa,
        },
        "contracts": records,
        "continuous": build_continuous_series(df),
    })

def get_echarts_tag(cache_path: Path, embed: bool) -> str:
    cdn_url = "https://cdn.jsdelivr.net/npm/echarts@5/dist/echarts.min.js"
    if not cache_path.exists():
        try:
            print("Caching echarts.min.js locally (one-time download)...")
            r = requests.get(cdn_url, timeout=30, verify=SSL_VERIFY)
            r.raise_for_status()
            cache_path.write_text(r.text, encoding="utf-8")
            print(f"Cached -> {cache_path}")
        except Exception as e:
            print(f"Could not download echarts.min.js ({e}); falling back to CDN tag.")
            return f'<script src="{cdn_url}"></script>'
    if embed:
        return f"<script>{cache_path.read_text(encoding='utf-8')}</script>"
    return f'<script src="{cache_path.name}"></script>'


# ==============================================================
# RUN
# ==============================================================

def main(argv=None):
    p = argparse.ArgumentParser(description="Build the ASX liquidity dashboard")
    p.add_argument("--as-of", help="build as at this date (yyyy-mm-dd); default latest")
    args = p.parse_args(argv)
    as_of = args.as_of

    tables_dir = ASX_DIR / "liquidity" / "ticker_history" / "tables"
    for sub in ("daily", "buckets", "trades", "offscreen"):
        files = list((tables_dir / sub).glob("*.csv")) if (tables_dir / sub).exists() else []
        print(f"{sub:<10}: {len(files)} monthly CSV(s) found")

    df_raw, oi_history, wait_5d_map, qa_info = load_daily_panel(ASX_DIR, as_of)
    print(f"Loaded {len(df_raw):,} contract-days across {df_raw['code'].nunique():,} contracts "
          f"({pd.to_datetime(df_raw['date']).min().date()} .. {pd.to_datetime(df_raw['date']).max().date()})")
    print(f"Settlement OI history rows: {len(oi_history):,}")

    scored = enrich_and_score(df_raw, oi_history)
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    try:
        scored.to_parquet(OUT_DIR / "daily_scores.parquet", index=False)
        print(f"Saved {OUT_DIR / 'daily_scores.parquet'}")
    except Exception:
        scored.to_csv(OUT_DIR / "daily_scores.csv", index=False)
        print(f"Saved {OUT_DIR / 'daily_scores.csv'} (CSV fallback)")

    payload = build_payload(scored, wait_5d_map, qa_info)
    html = TEMPLATE_HTML.replace(
        "/*__DASHBOARD_DATA__*/",
        "window.ASX_DATA = " + json.dumps(payload, separators=(",", ":")) + ";",
        1,
    ).replace(
        "<!--__ECHARTS_TAG__-->",
        get_echarts_tag(OUT_DIR / "echarts.min.js", EMBED_ECHARTS),
        1,
    )
    out_html = OUT_DIR / "dashboard.html"
    tmp = out_html.with_suffix(".tmp")
    tmp.write_text(html, encoding="utf-8")
    os.replace(tmp, out_html)                       # never leaves a half-written page

    meta = payload["meta"]
    (OUT_DIR / "meta.json").write_text(json.dumps(meta, indent=1), encoding="utf-8")
    print(f"Built {out_html} ({payload['meta']['n_contracts']} contracts as of {payload['meta']['as_of']})")
    return 0


if __name__ == "__main__":
    sys.exit(main())

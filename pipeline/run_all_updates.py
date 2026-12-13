import os
import re
import sys
import time
import random
import calendar
import threading
import urllib3
import requests
import pandas as pd
from datetime import date, datetime, timedelta
from collections import defaultdict, deque
import holidays
from zoneinfo import ZoneInfo

from asx_config import DATA_DIR, SSL_VERIFY, api_token

if SSL_VERIFY is False:   # set "ssl_verify" in config.json to your organisation's CA file instead
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

API_TOKEN = api_token()   # from the ASX_API_TOKEN environment variable, never from code
BASE_URL  = "https://www.asxenergy.com.au/api"

# ASX publishes open interest and tradelog finals at 07:30 the next morning (Sydney). This
# script appends dates and never goes back to them, so it only ever fetches dates whose
# finals are out - otherwise preliminary figures would be stored for good.
FINALS_AT_HOUR, FINALS_AT_MINUTE = 7, 30


# A date that fails (network error, ASX outage, ...) must not be skipped: these CSVs are
# appended and the next run starts after the LAST date written, so a gap would be permanent.
# Each section therefore stops at its first failed date (writing only the dates before it),
# and the script exits with code 1 so the daily build reports the failure and retries.
FAILURES = []


def _stop_section(section, date_str, e):
    FAILURES.append(f"{section} {date_str}: {type(e).__name__}: {e}")
    print(f"ERROR: {e}\n    -> stopping {section} here; {date_str} and later dates will be fetched next run")


def last_final_date(now=None):
    now = now or datetime.now(ZoneInfo("Australia/Sydney"))
    d = now.date() - timedelta(days=1)
    finals_out = (now.hour, now.minute) >= (FINALS_AT_HOUR, FINALS_AT_MINUTE)
    return d if finals_out else d - timedelta(days=1)

HEADERS = {
    "Authorization": f"Bearer {API_TOKEN}",
    "Accept": "application/json",
}

# ==============================================================
# RATE LIMITING / RETRY
# ASX limits: max 10 requests/second, max 60 requests/minute per user.
# RateLimiter proactively throttles outgoing requests to stay under both
# caps; api_request() wraps every HTTP call with automatic retry-with-
# backoff if a 429 slips through anyway (or a transient network error
# occurs), so one rate-limit hit or blip doesn't kill an entire run.
# ==============================================================

_RATE_PER_SECOND = 9   # slightly under the stated 10/sec, as a safety margin
_RATE_PER_MINUTE = 58  # slightly under the stated 60/min, as a safety margin


class RateLimiter:
    def __init__(self, per_second, per_minute):
        self.per_second = per_second
        self.per_minute = per_minute
        self._second_times = deque()
        self._minute_times = deque()
        self._lock = threading.Lock()

    def wait(self):
        with self._lock:
            while True:
                now = time.monotonic()
                while self._second_times and now - self._second_times[0] >= 1.0:
                    self._second_times.popleft()
                while self._minute_times and now - self._minute_times[0] >= 60.0:
                    self._minute_times.popleft()

                sleep_for = 0.0
                if len(self._second_times) >= self.per_second:
                    sleep_for = max(sleep_for, 1.0 - (now - self._second_times[0]) + 0.01)
                if len(self._minute_times) >= self.per_minute:
                    sleep_for = max(sleep_for, 60.0 - (now - self._minute_times[0]) + 0.01)

                if sleep_for <= 0:
                    break
                time.sleep(sleep_for)

            self._second_times.append(now)
            self._minute_times.append(now)


_rate_limiter = RateLimiter(_RATE_PER_SECOND, _RATE_PER_MINUTE)


def api_request(method, url, max_retries=5, **kwargs):
    """requests.request() wrapper that rate-limits proactively and retries
    on 429 / transient network errors with backoff, instead of raising and
    aborting the whole run."""
    kwargs.setdefault("timeout", 30)
    kwargs.setdefault("verify", SSL_VERIFY)
    attempt = 0
    while True:
        attempt += 1
        _rate_limiter.wait()
        try:
            response = requests.request(method, url, **kwargs)
        except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
            if attempt > max_retries:
                raise
            backoff = min(30, 2 ** attempt) + random.uniform(0, 1)
            print(f"    Network error ({e}) - retrying in {backoff:.1f}s "
                  f"(attempt {attempt}/{max_retries})")
            time.sleep(backoff)
            continue

        if response.status_code == 429:
            if attempt > max_retries:
                print(f"    Still rate limited (429) after {max_retries} retries - giving up on this request")
                return response
            retry_after = response.headers.get("Retry-After")
            if retry_after:
                try:
                    wait_s = float(retry_after)
                except ValueError:
                    wait_s = 60.0
            else:
                wait_s = min(60, 2 ** attempt) + random.uniform(0, 1)
            print(f"    Rate limited (429) - waiting {wait_s:.1f}s (attempt {attempt}/{max_retries})")
            time.sleep(wait_s)
            continue

        return response


def api_get(url, **kwargs):
    return api_request("GET", url, **kwargs)


# ==============================================================
# VALID DATES CACHE
# ==============================================================
_valid_dates_cache = None

def get_valid_dates():
    """Fetches and caches valid trading dates to avoid querying weekends/holidays."""
    global _valid_dates_cache
    if _valid_dates_cache is not None:
        return _valid_dates_cache
        
    print("Fetching valid trading dates from ASX...")
    response = api_get(
        f"{BASE_URL}/dates",
        headers=HEADERS,
        params={"futures": "au_electricity"}
    )
    response.raise_for_status()
    
    # The API actually returns {"dates": [...]}, not {"data": [...]} as documented
    raw_dates = response.json().get("dates", [])
    
    if not raw_dates:
        print("Warning: No valid dates returned from the API.")
        return []
    
    # Convert to sorted datetime.date objects for easy comparison
    _valid_dates_cache = sorted([
        datetime.strptime(d, "%Y%m%d").date() for d in raw_dates
    ])
    return _valid_dates_cache
  
# ==============================================================
# CONSOLIDATED FETCH
# Quarterly settlement, yearly settlement, and open interest all need the
# same raw "au_electricity" futures rows for a given date. This cache means
# that data is fetched once per date per run, not once per section per date.
# ==============================================================

_au_electricity_futures_cache = {}


def fetch_au_electricity_futures_raw(dt):
    date_str = dt.strftime("%Y%m%d")
    if date_str in _au_electricity_futures_cache:
        return _au_electricity_futures_cache[date_str]
    response = api_get(
        f"{BASE_URL}/data",
        headers=HEADERS,
        params={"futures": "au_electricity", "date": date_str},
    )
    if response.status_code == 404:
        rows = []
    else:
        response.raise_for_status()
        rows = response.json().get("data", [])
    _au_electricity_futures_cache[date_str] = rows
    return rows


# ==============================================================
# SHARED PRODUCT-CODE REFERENCE (from the ASX Product Codes cheat
# sheet + Fact Sheet + 2026-2030 Contract Sizes doc). Used by both
# the tradelog parser and the open-interest aggregator so there is
# one source of truth for contract sizing.
# ==============================================================

# Region is AU-only by design - NZ electricity is out of scope for this feed.
LOCATION_MAP = {"N": "NSW", "V": "VIC", "Q": "QLD", "S": "SA"}

MONTH_CODE_MAP = {  # 1-letter expiry code -> calendar month, used by Monthly Base futures (E)
    "F": 1, "G": 2, "H": 3, "J": 4, "K": 5, "M": 6,
    "N": 7, "Q": 8, "U": 9, "V": 10, "X": 11, "Z": 12,
}
QUARTER_END_MONTH = {"H": 3, "M": 6, "U": 9, "Z": 12}  # quarter futures/cap expiry code -> quarter-end month
STRIP_PERIOD_MAP  = {"Z": "Calendar Year", "M": "Financial Year"}  # year-strip futures/options expiry code
PERIOD_SHORT = {"Calendar Year": "Cal", "Financial Year": "Fin"}  # abbreviation used in English name only

# load_char (position 0 of the code prefix) -> product family, for calendar-quarter products
QUARTER_LOADS = {
    "B": "Base",
    "P": "Peak",
    "M": "Morning Peak",
    "N": "Evening Peak",
}
# load_char -> product family, for year-strip products
STRIP_LOADS = {
    "H": "Base",
    "D": "Peak",
    "J": "Morning Peak",
    "L": "Evening Peak",
    "R": "Cap",
}
# Only Base-load products have documented options (Average Rate Options over Base
# Quarter futures, and Base Calendar/Financial Year Strip Options) - no Peak/Cap options
# are listed in the ASX Fact Sheet, so option parsing is intentionally restricted to these.
OPTION_ELIGIBLE_LOADS = {"B", "H"}


def _quarter_months(quarter):
    return {1: [1, 2, 3], 2: [4, 5, 6], 3: [7, 8, 9], 4: [10, 11, 12]}[quarter]


def days_in_month(year, month):
    return calendar.monthrange(year, month)[1]


def days_in_quarter(year, quarter):
    return sum(days_in_month(year, m) for m in _quarter_months(quarter))


def days_in_calendar_year(year):
    return (date(year + 1, 1, 1) - date(year, 1, 1)).days


def days_in_financial_year(end_year):
    # ASX financial-year strips are labelled by their end year, e.g. "2026" = 1 Jul 2025 - 30 Jun 2026
    return (date(end_year, 7, 1) - date(end_year - 1, 7, 1)).days


def quarter_bounds(year, quarter):
    months = _quarter_months(quarter)
    start = date(year, months[0], 1)
    end = date(year, months[-1], days_in_month(year, months[-1]))
    return start, end


def calendar_year_bounds(year):
    return date(year, 1, 1), date(year, 12, 31)


def financial_year_bounds(end_year):
    return date(end_year - 1, 7, 1), date(end_year, 6, 30)


STRIP_OPTION_WEEKS_PRIOR = 6

def _au_holidays(state, years):
    hd = holidays.country_holidays("AU", subdiv=(state or "NSW"), years=years)
    return {d for d, name in hd.items()
            if not ("ANZAC" in name and "observed" in name.lower())}

def _roll_forward_business_day(d, state=None):
    hols = _au_holidays(state, [d.year, d.year + 1])
    while d.weekday() >= 5 or d in hols:
        d += timedelta(days=1)
    return d

def strip_option_last_trading_day(period, year, state=None):
    """6 weeks before the day immediately preceding the start of the strip's
    first contract quarter; rolls FORWARD to the next business day."""
    if period == "Calendar Year":
        strip_start = date(year, 1, 1)
    elif period == "Financial Year":
        strip_start = date(year - 1, 7, 1)   # Fin strips labelled by end year
    else:
        return None
    anchor = strip_start - timedelta(days=1)
    return _roll_forward_business_day(anchor - timedelta(weeks=STRIP_OPTION_WEEKS_PRIOR), state)


def peak_hours_between(start_dt, end_dt_inclusive, state):
    """Peak Load Profile: 07:00-22:00 (15h), Mon-Fri, excluding AU public holidays
    for the given state. ANZAC-observed is treated as a trading day (matches the
    convention already used elsewhere in this pipeline)."""
    years = list(range(start_dt.year, end_dt_inclusive.year + 1))
    hols = _au_holidays(state, years)
    total, cur = 0, start_dt
    while cur <= end_dt_inclusive:
        if cur.weekday() < 5 and cur not in hols:
            total += 15
        cur += timedelta(days=1)
    return total


def contract_hours(load_family, period_kind, year, quarter=None, month=None, state=None):
    """
    Single source of truth for contract size (in MWh, since 1 MW x 1 hour = 1 MWh).
    load_family : 'Base' | 'Peak' | 'Morning Peak' | 'Evening Peak' | 'Cap'
    period_kind : 'Month' | 'Quarter' | 'Calendar Year' | 'Financial Year'
    Base/Cap    -> every hour of every day (base load profile)
    Peak        -> 15h/day, Mon-Fri, excl. public holidays (needs `state`)
    Morning Peak-> 3h/day, every day (06:00-09:00)
    Evening Peak-> 5h/day, every day (16:00-21:00)
    """
    if period_kind == "Month":
        days = days_in_month(year, month)
        bounds = (date(year, month, 1), date(year, month, days_in_month(year, month)))
    elif period_kind == "Quarter":
        days = days_in_quarter(year, quarter)
        bounds = quarter_bounds(year, quarter)
    elif period_kind == "Calendar Year":
        days = days_in_calendar_year(year)
        bounds = calendar_year_bounds(year)
    elif period_kind == "Financial Year":
        days = days_in_financial_year(year)
        bounds = financial_year_bounds(year)
    else:
        return None

    if load_family in ("Base", "Cap"):
        return days * 24
    if load_family == "Morning Peak":
        return days * 3
    if load_family == "Evening Peak":
        return days * 5
    if load_family == "Peak":
        return peak_hours_between(bounds[0], bounds[1], state)
    return None


# ==============================================================
# TRADELOG
# ==============================================================

TRADELOG_CSV = str(DATA_DIR / "tradelog" / "tradelog.csv")

TRADE_TYPE_MAP = {
    "N": "On Screen", "B": "Block", "Z": "Strip Legs",
    "E": "Exchange for Physical", "X": "Block",
}


def parse_code_tradelog(code):
    result = {
        "Product": None, "Load": None, "Location": None,
        "Period": None, "Year": None, "Contract type": None,
        "English name": None, "Last trading day": None,
        "Contract MWh": None, "Strike": None, "Option type": None,
        "Underlying code": None,
    }
    code = code.upper().strip()
    year_match = re.search(r"(\d{4})", code)
    if not year_match:
        return result
    year = int(year_match.group(1))
    result["Year"] = year
    prefix = code[:year_match.start()]
    suffix = code[year_match.end():]
    if len(prefix) < 3:
        return result

    load_char, location_char, period_char = prefix[0], prefix[1], prefix[2]
    location = LOCATION_MAP.get(location_char)
    # Surface unrecognised region codes (e.g. NZ, or anything unexpected) instead of
    # silently mislabeling them - they'll show up as the raw character in the output.
    result["Location"] = location or location_char

    is_option = bool(suffix) and suffix[0] in ("P", "C") and load_char in OPTION_ELIGIBLE_LOADS
    if is_option:
        opt_type = "Put" if suffix[0] == "P" else "Call"
        strike_raw = re.sub(r"[^0-9]", "", suffix[1:])
        strike_dollars = int(strike_raw) / 100 if strike_raw else None
        result["Option type"] = opt_type
        result["Product"] = "Option"
        result["Strike"] = strike_dollars
        result["Underlying code"] = f"{prefix}{year}"

    # --- $300 Cap quarter futures: G ---
    if load_char == "G":
        qend = QUARTER_END_MONTH.get(period_char)
        if qend is None:
            return result
        quarter = (qend - 1) // 3 + 1
        last_month = _quarter_months(quarter)[-1]
        result["Product"]          = "Cap"
        result["Load"]             = "Cap"
        result["Period"]           = f"Q{quarter}"
        result["Contract type"]    = "Cap"
        result["Contract MWh"]     = contract_hours("Cap", "Quarter", year, quarter=quarter)
        result["Last trading day"] = date(year, last_month, days_in_month(year, last_month)).strftime("%Y-%m-%d")
        result["English name"]     = f"Base Cap {location} Q{quarter} {year}"
        return result

    # --- Year strips: H (Base), D (Peak), J (Morning Peak), L (Evening Peak), R (Cap) ---
    # (also covers Base Strip Options, which reuse the "H" code)
    if load_char in STRIP_LOADS:
        family = STRIP_LOADS[load_char]
        period = STRIP_PERIOD_MAP.get(period_char)
        if period is None:
            return result
        short_period = PERIOD_SHORT.get(period, period)
        result["Load"]             = family
        result["Period"]           = short_period
        result["Contract MWh"]     = contract_hours(family, period, year, state=location)

        if is_option:
            _ltd = strip_option_last_trading_day(period, year, state=location)
            result["Last trading day"] = _ltd.strftime("%Y-%m-%d") if _ltd else None
            result["Contract type"] = "Fin option" if period == "Financial Year" else "Cal option"
            name = f"{family} {result['Option type']} Option {location} {short_period} {year}"
            if result["Strike"]:
                name += f" @ ${result['Strike']:,.2f}"
            result["English name"] = name
        else:
            result["Last trading day"] = (date(year, 12, 31) if period == "Calendar Year"
                                          else date(year, 6, 30)).strftime("%Y-%m-%d")
            result["Product"]       = "Future"
            result["Contract type"] = f"{family} strip futures"
            result["English name"]  = f"{family} Strip Future {location} {short_period} {year}"
        return result

    # --- Monthly Base futures: E ---
    if load_char == "E":
        month = MONTH_CODE_MAP.get(period_char)
        if month is None:
            return result
        month_name = calendar.month_name[month]
        result["Product"]          = "Future"
        result["Load"]             = "Base"
        result["Period"]           = month_name
        result["Contract type"]    = "Base month futures"
        result["Contract MWh"]     = contract_hours("Base", "Month", year, month=month)
        result["Last trading day"] = date(year, month, days_in_month(year, month)).strftime("%Y-%m-%d")
        result["English name"]     = f"Base Future {location} {month_name} {year}"
        return result

    # --- Quarter futures: B (Base), P (Peak), M (Morning Peak), N (Evening Peak) ---
    # (also covers Average Rate Options, which reuse the "B" code)
    if load_char in QUARTER_LOADS:
        family = QUARTER_LOADS[load_char]
        qend = QUARTER_END_MONTH.get(period_char)
        if qend is None:
            return result
        quarter = (qend - 1) // 3 + 1
        last_month = _quarter_months(quarter)[-1]
        result["Load"]             = family
        result["Period"]           = f"Q{quarter}"
        result["Contract MWh"]     = contract_hours(family, "Quarter", year, quarter=quarter, state=location)
        result["Last trading day"] = date(year, last_month, days_in_month(year, last_month)).strftime("%Y-%m-%d")
        if is_option:
            result["Contract type"] = "Average rate option"
            name = f"{family} {result['Option type']} Option {location} Q{quarter} {year}"
            if result["Strike"]:
                name += f" @ ${result['Strike']:,.2f}"
            result["English name"] = name
        else:
            result["Product"]      = "Future"
            result["Contract type"] = f"{family} quarter futures"
            result["English name"] = f"{family} Future {location} Q{quarter} {year}"
        return result

    return result  # unrecognised load_char - flagged by the caller below


def enrich_tradelog_row(row):
    date_obj = datetime.strptime(row["date"], "%Y%m%d")
    code     = row.get("code", "")
    parsed   = parse_code_tradelog(code)
    if parsed["Product"] is None:
        print(f"    WARNING: could not parse code '{code}' - check for a new/unhandled product type")
    volume   = int(row.get("volume", 0))
    price    = float(row.get("price", 0))
    hours    = int(row.get("hours", parsed.get("Contract MWh") or 0))
    face_val = float(row.get("face_value", price * volume * hours))
    vol_mwh  = volume * hours
    trade_type_raw = row.get("trade_type", "")
    last_day_str   = parsed["Last trading day"]
    days_to_last   = (
        (date_obj - datetime.strptime(last_day_str, "%Y-%m-%d")).days
        if last_day_str else None
    )
    return {
        "Date":                     date_obj.strftime("%Y-%m-%d"),
        "Day":                      date_obj.strftime("%a"),
        "Time":                     row.get("time", ""),
        "Code":                     code,
        "Product":                  parsed["Product"],
        "Location":                 parsed["Location"],
        "Trade Code":               trade_type_raw,
        "Trade Type":               TRADE_TYPE_MAP.get(trade_type_raw, trade_type_raw),
        "Period":                   parsed["Period"],
        "Year":                     parsed["Year"],
        "Load":                     parsed["Load"],
        "Cleared Volume":           volume,
        "Price":                    price,
        "Face Value":               round(face_val, 2),
        "Volume x MWh":             vol_mwh,
        "Contract MWh":             hours or parsed["Contract MWh"],
        "English name":             parsed["English name"],
        "Contract type":            parsed["Contract type"],
        "Last trading day":         last_day_str,
        "Days to last trading day": days_to_last,
        "Delivery year":            parsed["Year"],
        "Strike":                   parsed["Strike"],
        "Option type":              parsed["Option type"],
        "Underlying code":          parsed["Underlying code"],
    }


def fetch_tradelog_date(dt):
    date_str = dt.strftime("%Y%m%d")
    response = api_get(
        f"{BASE_URL}/tradelog",
        headers=HEADERS,
        params={"market": "au_electricity", "date": date_str},
    )
    if response.status_code == 404:
        return []
    response.raise_for_status()
    rows = response.json().get("data", [])
    rows = [
        r for r in rows
        if not (
            r.get("code", "").upper().startswith("H") and
            r.get("code", "").upper().endswith("F")
        )
    ]
    return rows

TRADELOG_COLUMNS = [
    "Date", "Day", "Time", "Code", "Product", "Location",
    "Trade Code", "Trade Type", "Period", "Year", "Load",
    "Cleared Volume", "Price", "Face Value", "Volume x MWh",
    "Contract MWh", "English name", "Contract type",
    "Last trading day", "Days to last trading day", "Delivery year",
    "Strike", "Option type", "Underlying code",
]

def run_tradelog():
    print("\n" + "="*60)
    print("TRADELOG")
    print("="*60)
    with open(TRADELOG_CSV, "rb") as f:
        f.seek(0, 2)
        pos = f.tell()
        lines = []
        while pos > 0 and len(lines) < 2:
            pos -= 1
            f.seek(pos)
            lines = f.read().splitlines()
    last_line     = lines[-1].decode("utf-8-sig")
    last_date_str = last_line.split(",")[0].strip().strip('"')
    try:
        last_date = datetime.strptime(last_date_str, "%Y-%m-%d")
    except ValueError:
        last_date = datetime.strptime(last_date_str, "%d/%m/%Y")
    start_date = last_date + timedelta(days=1)
    print(f"Last date: {last_date.strftime('%Y-%m-%d')}, fetching from {start_date.strftime('%Y-%m-%d')}")
    
    new_rows = []
    valid_dates = get_valid_dates()
    today = last_final_date()   # was date.today(): only dates whose finals are out
    start_d = start_date.date() if isinstance(start_date, datetime) else start_date
    
    dates_to_fetch = [d for d in valid_dates if start_d <= d <= today]
    
    for d in dates_to_fetch:
        current = datetime.combine(d, datetime.min.time())
        date_str = current.strftime("%Y%m%d")
        print(f"  {date_str}...", end=" ")
        try:
            rows = fetch_tradelog_date(current)
            if rows:
                new_rows.extend([enrich_tradelog_row(r) for r in rows])
                print(f"{len(rows)} trades")
            else:
                print("no data")
        except Exception as e:
            _stop_section("tradelog", date_str, e)
            break
            
    if new_rows:
        df_new = pd.DataFrame(new_rows, columns=TRADELOG_COLUMNS)
        df_new.to_csv(TRADELOG_CSV, mode="a", header=False, index=False, encoding="utf-8-sig")
        print(f"Added {len(df_new)} rows")
    else:
        print("Already up to date")


# ==============================================================
# QUARTERLY SETTLEMENT
# (scope is intentionally Base quarter futures + Cap only - see filename -
#  matches the original "B"/"G" filter, unchanged)
# ==============================================================

QUARTERLY_CSV = str(DATA_DIR / "daily settlement" / "quarterly base futures caps daily settlement.csv")

def fetch_quarterly_date(dt):
    rows = fetch_au_electricity_futures_raw(dt)
    valid = {"B", "G"}
    seen, deduped = set(), []
    for r in rows:
        code = r.get("code", "").upper()
        if code and code[0] in valid and code not in seen:
            seen.add(code)
            deduped.append(r)
    return deduped

def enrich_quarterly_row(row, dt, prev_settle):
    date_str = dt.strftime("%Y-%m-%d")
    settle   = float(row.get("settle") or 0)
    volume   = int(row.get("volume") or 0)
    openint  = int(row.get("open_interest") or 0)
    code     = row.get("code", "")
    prior      = prev_settle.get(code)
    net_change = round(settle - prior, 2) if prior is not None else None

    contract_info = oi_parse_futures_code(code)
    hours     = contract_info["hours"] if contract_info else None
    is_annual = contract_info["is_annual"] if contract_info else False
    mwh_open_interest   = (openint * hours) if hours is not None else None
    face_value          = (openint * settle * hours) if hours is not None else None
    qtrly_equivalent_oi = (openint * 4 if is_annual else openint) if contract_info else None

    return {
        "date":       date_str,
        "open":       float(row.get("first") or 0),
        "high":       float(row.get("high") or 0),
        "low":        float(row.get("low") or 0),
        "settle":     settle,
        "net_change": net_change,
        "volume":     volume,
        "openint":    openint,
        "contract":   code,
        "mwh_open_interest":   mwh_open_interest,
        "face_value":          face_value,
        "qtrly_equivalent_oi": qtrly_equivalent_oi,
    }

QUARTERLY_COLUMNS = [
    "date", "open", "high", "low", "settle", "net_change",
    "volume", "openint", "contract",
    "mwh_open_interest", "face_value", "qtrly_equivalent_oi",
]


def _seed_prev_settle(csv_path, contract_col, date_col, settle_col, last_date_str):
    """Read the CSV once to build {contract: settle} as of last_date_str, so the
    first day fetched in a run has something to diff against for net_change."""
    try:
        df = pd.read_csv(csv_path, dtype=str, encoding="utf-8-sig")
    except Exception as e:
        print(f"  Warning: could not read {csv_path} to seed net_change ({e}) "
              f"- net_change will be blank for the first fetched day")
        return {}
    day_rows = df[df[date_col] == last_date_str]
    prev = {}
    for _, r in day_rows.iterrows():
        try:
            prev[r[contract_col]] = float(r[settle_col])
        except (TypeError, ValueError):
            continue
    return prev


def run_quarterly_settlement():
    print("\n" + "="*60)
    print("QUARTERLY SETTLEMENT")
    print("="*60)
    with open(QUARTERLY_CSV, "rb") as f:
        f.seek(0, 2)
        pos = f.tell()
        lines = []
        while pos > 0 and len(lines) < 2:
            pos -= 1
            f.seek(pos)
            lines = f.read().splitlines()
    last_line     = lines[-1].decode("utf-8-sig")
    last_date_str = last_line.split(",")[0].strip().strip('"')
    last_date     = datetime.strptime(last_date_str, "%Y-%m-%d")
    start_date    = last_date + timedelta(days=1)
    print(f"Last date: {last_date.strftime('%Y-%m-%d')}, fetching from {start_date.strftime('%Y-%m-%d')}")

    prev_settle = _seed_prev_settle(QUARTERLY_CSV, "contract", "date", "settle",
                                     last_date.strftime("%Y-%m-%d"))

    new_rows = []
    valid_dates = get_valid_dates()
    today = last_final_date()   # was date.today(): only dates whose finals are out
    start_d = start_date.date() if isinstance(start_date, datetime) else start_date
    
    dates_to_fetch = [d for d in valid_dates if start_d <= d <= today]
    
    for d in dates_to_fetch:
        current = datetime.combine(d, datetime.min.time())
        date_str = current.strftime("%Y%m%d")
        print(f"  {date_str}...", end=" ")
        try:
            rows = fetch_quarterly_date(current)
            if rows:
                day_enriched = [enrich_quarterly_row(r, current, prev_settle) for r in rows]
                new_rows.extend(day_enriched)
                for r in day_enriched:
                    prev_settle[r["contract"]] = r["settle"]
                print(f"{len(rows)} contracts")
            else:
                print("no data")
        except Exception as e:
            _stop_section("quarterly settlement", date_str, e)
            break
            
    if new_rows:
        df_new = pd.DataFrame(new_rows, columns=QUARTERLY_COLUMNS)
        df_new.to_csv(QUARTERLY_CSV, mode="a", header=False, index=False, encoding="utf-8-sig")
        print(f"Added {len(df_new)} rows")
    else:
        print("Already up to date")


# ==============================================================
# YEARLY SETTLEMENT
# (scope is intentionally Base strip futures + Cap strip only - see filename -
#  matches the original "au_electricity"->H filter + R_CODES, unchanged)
# ==============================================================

YEARLY_CSV = str(DATA_DIR / "daily settlement" / "yearly base futures caps daily settlement.csv")

# Cap year-strip codes, fetched individually because they are not in the au_electricity bulk
# pull. ASX's initial codes are three letters (load, state, period - e.g. "BNH"), so the
# two-letter "RN" form may be rejected (HTTP 400) and was skipped silently. Both forms are
# asked for now; duplicates are dropped by the `seen` set, and rejected forms are reported.
R_CODES = ["RN", "RQ", "RS", "RV"] + [f"R{s}{p}" for s in "NQSV" for p in "ZM"]
_R_CODES_REJECTED = set()

def enrich_yearly_row(row, dt, prev_settle):
    date_str = dt.strftime("%Y-%m-%d")
    settle   = float(row.get("settle") or 0)
    volume   = int(row.get("volume") or 0)
    openint  = int(row.get("open_interest") or 0)
    code     = row.get("code", "")
    prior      = prev_settle.get(code)
    net_change = round(settle - prior, 2) if prior is not None else None

    contract_info = oi_parse_futures_code(code)
    hours     = contract_info["hours"] if contract_info else None
    is_annual = contract_info["is_annual"] if contract_info else False
    mwh_open_interest   = (openint * hours) if hours is not None else None
    face_value          = (openint * settle * hours) if hours is not None else None
    qtrly_equivalent_oi = (openint * 4 if is_annual else openint) if contract_info else None

    return {
        "date":       date_str,
        "open":       float(row.get("first") or 0),
        "high":       float(row.get("high") or 0),
        "low":        float(row.get("low") or 0),
        "settle":     settle,
        "net_change": net_change,
        "volume":     volume,
        "openint":    openint,
        "contract":   code,
        "mwh_open_interest":   mwh_open_interest,
        "face_value":          face_value,
        "qtrly_equivalent_oi": qtrly_equivalent_oi,
    }

YEARLY_COLUMNS = [
    "date", "open", "high", "low", "settle", "net_change",
    "volume", "openint", "contract",
    "mwh_open_interest", "face_value", "qtrly_equivalent_oi",
]

def fetch_yearly_date(dt, prev_settle):
    date_str = dt.strftime("%Y%m%d")
    all_rows, seen = [], set()
    # Errors are no longer caught here: a failed request fails the whole date (and the run
    # stops there), instead of silently storing the day without its strips or caps.
    for r in fetch_au_electricity_futures_raw(dt):
        code = r.get("code", "").upper()
        if code and code[0] == "H" and code not in seen:
            seen.add(code)
            all_rows.append(enrich_yearly_row(r, dt, prev_settle))
    for initial_code in R_CODES:
        if initial_code in _R_CODES_REJECTED:
            continue
        response = api_get(
            f"{BASE_URL}/data", headers=HEADERS,
            params={"futures": initial_code, "date": date_str},
        )
        if response.status_code == 404:          # no such contract that day
            continue
        if response.status_code == 400:          # ASX doesn't accept this code form
            _R_CODES_REJECTED.add(initial_code)
            print(f"\n    note: ASX rejects futures={initial_code} (HTTP 400) - skipping it this run", end=" ")
            continue
        response.raise_for_status()
        for r in response.json().get("data", []):
            code = r.get("code", "").upper()
            if code and code not in seen:
                seen.add(code)
                all_rows.append(enrich_yearly_row(r, dt, prev_settle))
    return all_rows

def run_yearly_settlement():
    print("\n" + "="*60)
    print("YEARLY SETTLEMENT")
    print("="*60)
    if not os.path.exists(YEARLY_CSV):
        pd.DataFrame(columns=YEARLY_COLUMNS).to_csv(YEARLY_CSV, index=False, encoding="utf-8-sig")
        last_date  = datetime(2009, 1, 1)
        start_date = last_date
    else:
        with open(YEARLY_CSV, "rb") as f:
            f.seek(0, 2)
            pos = f.tell()
            lines = []
            while pos > 0 and len(lines) < 2:
                pos -= 1
                f.seek(pos)
                lines = f.read().splitlines()
        last_line     = lines[-1].decode("utf-8-sig")
        last_date_str = last_line.split(",")[0].strip().strip('"')
        try:
            last_date = datetime.strptime(last_date_str, "%Y-%m-%d")
        except ValueError:
            last_date = datetime.strptime(last_date_str, "%d/%m/%Y")
        start_date = last_date + timedelta(days=1)
    print(f"Last date: {last_date.strftime('%Y-%m-%d')}, fetching from {start_date.strftime('%Y-%m-%d')}")

    prev_settle = _seed_prev_settle(YEARLY_CSV, "contract", "date", "settle",
                                     last_date.strftime("%Y-%m-%d"))

    new_rows = []
    valid_dates = get_valid_dates()
    today = last_final_date()   # was date.today(): only dates whose finals are out
    start_d = start_date.date() if isinstance(start_date, datetime) else start_date
    
    dates_to_fetch = [d for d in valid_dates if start_d <= d <= today]
    
    for d in dates_to_fetch:
        current = datetime.combine(d, datetime.min.time())
        date_str = current.strftime("%Y%m%d")
        print(f"  {date_str}...", end=" ")
        try:
            rows = fetch_yearly_date(current, prev_settle)
            if rows:
                new_rows.extend(rows)
                for r in rows:
                    prev_settle[r["contract"]] = r["settle"]
                print(f"{len(rows)} contracts")
            else:
                print("no data")
        except Exception as e:
            _stop_section("yearly settlement", date_str, e)
            break
            
    if new_rows:
        df_new = pd.DataFrame(new_rows, columns=YEARLY_COLUMNS)
        df_new.to_csv(YEARLY_CSV, mode="a", header=False, index=False, encoding="utf-8-sig")
        print(f"Added {len(df_new)} rows")
    else:
        print("Already up to date")


# ==============================================================
# OPEN INTEREST
# Comprehensive by design (no filename-implied scope restriction), so this
# covers every documented AU product family: Base Month, Base Quarter/Strip,
# Peak/Morning Peak/Evening Peak (Quarter + Strip), Cap (Quarter + Strip),
# and the two documented option types (Average Rate options, Base Strip
# "Swaptions"). Peak options are NOT included - no such product is listed in
# the ASX Fact Sheet, and the original script's "Peak option" bucket was
# never actually populated (a mislabeled entry mapped to "Peak futures"
# instead), so it was always silently zero.
# ==============================================================

OI_CSV = str(DATA_DIR / "open interest" / "open interest.csv")

REGION_CODE = LOCATION_MAP  # same AU region table used for tradelog parsing

def oi_parse_strike(code):
    if len(code) < 9:
        return 0.0
    try:
        return int(code[-8:-1]) / 100.0
    except ValueError:
        return 0.0

def oi_parse_futures_code(code):
    """Returns {state, product_type, is_annual, hours} or None if unrecognised.
    Base Month (E) is folded into 'Base futures' alongside Base Quarter/Strip.
    Peak, Morning Peak, and Evening Peak - in both quarter and year-strip form -
    are all folded into a single 'Peak futures' bucket."""
    clean = code.rstrip("F")
    if len(clean) < 7:
        return None
    p_char, r_char, m_char = clean[0].upper(), clean[1].upper(), clean[2].upper()
    try:
        year = int(clean[3:7])
    except ValueError:
        return None
    state = REGION_CODE.get(r_char)
    if state is None:
        return None

    if p_char == "E":  # Monthly Base futures - folded into Base futures
        month = MONTH_CODE_MAP.get(m_char)
        if month is None:
            return None
        hours = contract_hours("Base", "Month", year, month=month)
        return {"state": state, "product_type": "Base futures", "is_annual": False, "hours": hours}

    if p_char in QUARTER_LOADS or p_char == "G":
        family = QUARTER_LOADS.get(p_char, "Cap")
        qend = QUARTER_END_MONTH.get(m_char)
        if qend is None:
            return None
        quarter = (qend - 1) // 3 + 1
        hours = contract_hours(family, "Quarter", year, quarter=quarter, state=state)
        if p_char == "G":
            bucket = "Cap"
        elif family == "Base":
            bucket = "Base futures"
        else:
            bucket = "Peak futures"  # Peak, Morning Peak, Evening Peak all combined
        return {"state": state, "product_type": bucket, "is_annual": False, "hours": hours}

    if p_char in STRIP_LOADS:
        family = STRIP_LOADS[p_char]
        period = STRIP_PERIOD_MAP.get(m_char)
        if period is None:
            return None
        hours = contract_hours(family, period, year, state=state)
        if family == "Cap":
            bucket = "Cap"
        elif family == "Base":
            bucket = "Base futures"
        else:
            bucket = "Peak futures"
        return {"state": state, "product_type": bucket, "is_annual": True, "hours": hours}

    return None

def oi_parse_options_code(code):
    """Returns {state, product_type, is_annual, hours, strike} or None.
    Scoped to the two documented AU electricity option products: Average Rate
    Options (over Base quarter futures, code 'B') and Base Strip Options
    (Swaptions, code 'H'). No Peak/Cap options are documented in the Fact Sheet."""
    clean = code.rstrip("F")
    if len(clean) <= 8:
        return None
    underlying = clean[:-8]
    if len(underlying) < 6:
        return None
    p_char, r_char, m_char = underlying[0].upper(), underlying[1].upper(), underlying[2].upper()
    try:
        year = int(underlying[3:7])
    except ValueError:
        return None
    state = REGION_CODE.get(r_char)
    if state is None:
        return None

    if p_char == "B":
        qend = QUARTER_END_MONTH.get(m_char)
        if qend is None:
            return None
        quarter = (qend - 1) // 3 + 1
        hours = contract_hours("Base", "Quarter", year, quarter=quarter)
        product_type, is_annual = "Average rate option", False
    elif p_char == "H":
        period = STRIP_PERIOD_MAP.get(m_char)
        if period is None:
            return None
        hours = contract_hours("Base", period, year)
        product_type, is_annual = "Swaption", True
    else:
        return None

    return {"state": state, "product_type": product_type, "is_annual": is_annual,
            "hours": hours, "strike": oi_parse_strike(clean)}

def oi_aggregate_futures(rows):
    buckets = defaultdict(lambda: {"oi":0.0, "mwh":0.0, "fv":0.0, "qtrly_oi":0.0})
    for row in rows:
        code = row.get("code", "")
        try:
            oi     = float(row.get("open_interest") or 0)
            settle = float(row.get("settle")         or 0)
        except (TypeError, ValueError):
            continue
        if oi == 0:
            continue
        info = oi_parse_futures_code(code)
        if info is None:
            continue
        key      = (info["state"], info["product_type"])
        qtrly_oi = oi * 4 if info["is_annual"] else oi
        b = buckets[key]
        b["oi"]       += oi
        b["mwh"]      += oi * info["hours"]
        b["fv"]       += oi * settle * info["hours"]
        b["qtrly_oi"] += qtrly_oi
    return buckets

def oi_aggregate_options(rows):
    buckets = defaultdict(lambda: {"oi":0.0, "mwh":0.0, "fv":0.0, "qtrly_oi":0.0})
    for row in rows:
        code = row.get("code", "")
        try:
            oi = float(row.get("open_interest") or 0)
        except (TypeError, ValueError):
            continue
        if oi == 0:
            continue
        info = oi_parse_options_code(code)
        if info is None:
            continue
        key      = (info["state"], info["product_type"])
        qtrly_oi = oi * 4 if info["is_annual"] else oi
        b = buckets[key]
        b["oi"]       += oi
        b["mwh"]      += oi * info["hours"]
        b["fv"]       += oi * (info.get("strike") or 0.0) * info["hours"]
        b["qtrly_oi"] += qtrly_oi
    return buckets

def oi_merge_buckets(futures_buckets, options_buckets):
    combined = defaultdict(lambda: {"oi":0.0, "mwh":0.0, "fv":0.0, "qtrly_oi":0.0})
    for src in (futures_buckets, options_buckets):
        for key, vals in src.items():
            t = combined[key]
            for k in ("oi", "mwh", "fv", "qtrly_oi"):
                t[k] += vals[k]
    records = [
        {"state": state, "product_type": pt, "open_interest": v["oi"],
         "mwh": v["mwh"], "face_value": v["fv"], "qtrly_equiv_oi": v["qtrly_oi"]}
        for (state, pt), v in combined.items()
    ]
    return pd.DataFrame(records) if records else pd.DataFrame()

OI_ALL_STATES   = ["NSW", "VIC", "QLD", "SA"]
OI_ALL_PRODUCTS = [
    "Average rate option", "Base futures", "Cap",
    "Peak futures", "Peak option", "Swaption",
]

def oi_build_rows(df, target_date):
    idx = pd.MultiIndex.from_product(
        [OI_ALL_STATES, OI_ALL_PRODUCTS], names=["state", "product_type"]
    )
    df = df.set_index(["state", "product_type"]).reindex(idx, fill_value=0).reset_index()
    prefix_col = {
        "face_value":                         "face_value",
        "mwh":                                "mwh",
        "open_interest":                      "open_interest",
        "quarterly_equivalent_open_interest": "qtrly_equiv_oi",
    }
    rows = []
    for _, r in df.iterrows():
        for prefix, col in prefix_col.items():
            rows.append({
                "Date":        target_date.strftime("%Y-%m-%d"),
                "State":       r["state"],
                "Prefix":      prefix,
                "ProductType": r["product_type"],
                "Value":       r[col],
            })
    return pd.DataFrame(rows)

def oi_fetch_for_date(target_date, date_str):
    # Errors are no longer caught here: a failed futures or options request fails the date
    # (and the run stops there) instead of storing "no data" or open interest without options.
    futures_rows = fetch_au_electricity_futures_raw(target_date)
    r = api_get(
        f"{BASE_URL}/data",
        headers=HEADERS,
        params={"options": "au_electricity", "date": date_str},
    )
    if r.status_code == 404:                     # genuinely no options data that day
        options_rows = []
    else:
        r.raise_for_status()
        raw = r.json().get("data", {})
        options_rows = raw if isinstance(raw, list) else raw.get("put", []) + raw.get("call", [])
    df = oi_merge_buckets(oi_aggregate_futures(futures_rows), oi_aggregate_options(options_rows))
    if df.empty:
        return None
    return oi_build_rows(df, target_date)

def run_open_interest():
    print("\n" + "="*60)
    print("OPEN INTEREST")
    print("="*60)
    with open(OI_CSV, "rb") as f:
        f.seek(0, 2)
        pos = f.tell()
        lines = []
        while pos > 0 and len(lines) < 2:
            pos -= 1
            f.seek(pos)
            lines = f.read().splitlines()
    last_line     = lines[-1].decode("utf-8-sig")
    last_date_str = last_line.split(",")[0].strip().strip('"')
    last_date     = datetime.strptime(last_date_str, "%Y-%m-%d").date()
    start_date    = last_date + timedelta(days=1)
    today         = last_final_date()   # was date.today()
    print(f"Last date: {last_date}, fetching from {start_date}")
    if start_date > today:
        print("Already up to date")
        return
        
    new_frames = []
    valid_dates = get_valid_dates()
    
    dates_to_fetch = [d for d in valid_dates if start_date <= d <= today]
    
    for d in dates_to_fetch:
        current = datetime.combine(d, datetime.min.time())
        date_str = current.strftime("%Y%m%d")
        print(f"  {date_str}...", end=" ")
        try:
            frame = oi_fetch_for_date(current, date_str)
            if frame is not None:
                new_frames.append(frame)
                print(f"{len(frame)} rows")
            else:
                print("no data")
        except Exception as e:
            _stop_section("open interest", date_str, e)
            break
            
    if new_frames:
        df_new = pd.concat(new_frames, ignore_index=True)
        df_new.to_csv(OI_CSV, mode="a", header=False, index=False, encoding="utf-8-sig")
        print(f"Added {len(df_new)} rows")
    else:
        print("Already up to date")


# ==============================================================
# RUN ALL
# ==============================================================

if __name__ == "__main__":
    run_tradelog()
    run_quarterly_settlement()
    run_yearly_settlement()
    run_open_interest()

    print("\n" + "="*60)
    if FAILURES:
        print("PIPELINE STOPPED EARLY - these will be retried on the next run:")
        for f in FAILURES:
            print("  -", f)
        print("="*60)
        sys.exit(1)
    print("PIPELINE COMPLETE")
    print("="*60)

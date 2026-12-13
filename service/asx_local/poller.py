"""
ASX Energy live poller - provisional same-day figures, refreshed every minute.

Runs inside the local service as a background task. During Pre-open and
Trading it makes 5 requests a minute (state, ticker, trades, message board, intraday), keeps
today's order book and trades in memory, and writes to the drive:
    <ticker_history>/provisional/<yyyymmdd>/ticker_live.csv   every ticker message, as received
    <ticker_history>/provisional/<yyyymmdd>/live.json         the latest snapshot (every minute)
The morning build never reads these folders (it re-downloads the day from ASX after the
07:30 finals), so provisional data can't leak into the final files.

Everything here is PROVISIONAL. The morning pipeline (tradelog finals at 07:30) stays
the source of truth; it overwrites the daily dashboard and this file starts afresh.

Rules carried over from asx_liquidity.py:
  R1  each book message is a full snapshot of best bid/ask; a blank side = no order
  R2  session 10:00:00-16:00:00 Sydney; earlier messages set the opening book
  R5  a trade at the ask of the book as at the end of the PREVIOUS second is a buy,
      at the bid a sell; anything else is left unsigned here (no fallbacks intraday)
Provisional stand-in for R4 (the tradelog isn't final until 07:30):
  - $0 prints are strip legs and excluded
  - prints more than 25% from the prior settle are treated as error trades and excluded
  - block trades never appear in the ticker; they come from /api/trades (block = true)
"""

import asyncio
import csv
import json
import logging
import os
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx

SYD = ZoneInfo("Australia/Sydney")
BASE_URL = "https://www.asxenergy.com.au/api"
MARKET = "au_electricity"
SESSION_OPEN, SESSION_CLOSE = 10 * 3600, 16 * 3600
OFF_MARKET = 0.25                     # same threshold as asx_liquidity.OFF_MARKET_TRADE
ACTIVE_STATES = {"Pre-open", "Trading"}
MAX_EVENTS = 200

log = logging.getLogger("poller")


class FatalAuth(RuntimeError):
    """401/403: the token is wrong, expired or not entitled. Retrying won't help."""


def _f(v):
    try:
        x = float(v)
        return x if x == x else None
    except (TypeError, ValueError):
        return None


def _sod(hhmmss):
    return int(hhmmss[0:2]) * 3600 + int(hhmmss[2:4]) * 60 + int(hhmmss[4:6])


def _key(m):
    return json.dumps(m, sort_keys=True)


class BoundaryCursor:
    """Incremental fetch with an inclusive `from` (to the second).

    Asking again from the last second seen returns that second's messages a second
    time, mixed with any that arrived later in the same second. Remembering how many
    copies of each message we already took at that second drops exactly the repeats,
    so two genuinely identical trades in one second are both kept."""

    def __init__(self):
        self.second = None            # HHmmss of the latest second seen
        self.taken = Counter()        # messages already taken at that second

    def param(self):
        return self.second

    def take(self, msgs, second_of):
        """msgs in chronological order -> the new ones; advances the cursor."""
        skip = Counter(self.taken) if self.second else Counter()
        new = []
        for m in msgs:
            s = second_of(m)
            if self.second and s < self.second:
                continue
            if self.second and s == self.second:
                k = _key(m)
                if skip[k] > 0:
                    skip[k] -= 1
                    continue
            new.append(m)
        if msgs:
            last = max(second_of(m) for m in msgs)
            at_last = Counter(_key(m) for m in msgs if second_of(m) == last)
            if last == self.second:
                at_last = at_last | self.taken   # keep the larger count per message
            self.second, self.taken = last, at_last
        return new


TICKER_COLUMNS = ["received_at", "time", "code", "type", "bid", "bid_size", "ask", "ask_size",
                  "price", "volume", "settle", "timestamp_settle"]


class Poller:
    def __init__(self, token, out_root, client=None, verify=True):
        self.client = client or httpx.AsyncClient(
            base_url=BASE_URL,
            headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            timeout=httpx.Timeout(30.0, read=180.0),   # a full day of ticker is large
            verify=verify,                              # True, or your organisation's CA file
        )
        self.out_root = Path(out_root)
        self.market_state = "unknown"
        self.last_poll = None
        self.last_error = None
        self.snapshot = None
        self.paused = False       # set by the daily build so the two never share the rate limit
        self.day = None
        self._reset(None)

    # ------------------------------------------------------------------ state
    def _reset(self, day):
        self.day = day
        self.ds = day.strftime("%Y%m%d") if day else ""
        self.dir = self.out_root / self.ds if day else None
        if self.dir and (self.dir / "live.json").exists():
            self.snapshot = self._load_previous()
        self.cur = {"ticker": BoundaryCursor(), "trades": BoundaryCursor(),
                    "messages": BoundaryCursor()}
        self.books = defaultdict(list)    # code -> [(sod, bid, ask, bid_size, ask_size)]
        self.trades = defaultdict(list)   # code -> [(sod, price, volume)]
        self.settles = {}
        self.intraday = {}
        self.blocks = []
        self.rfqs = []
        self.final_done = False

    def _load_previous(self):
        try:
            return json.loads((self.dir / "live.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None

    # ------------------------------------------------------------------ http
    async def _get(self, path, **params):
        for attempt in range(4):
            r = await self.client.get(path, params=params)
            if r.status_code == 429:
                try:
                    wait = float(r.headers.get("Retry-After", ""))
                except ValueError:
                    wait = 5.0 * 2 ** attempt
                await asyncio.sleep(min(wait, 60))
                continue
            if r.status_code in (401, 403):
                raise FatalAuth(f"HTTP {r.status_code} on {path}: {r.text[:200]}")
            if r.status_code == 404:          # "data not found" (e.g. nothing yet today)
                return None
            r.raise_for_status()
            return r.json()
        raise RuntimeError(f"still rate limited on {path}")

    # ------------------------------------------------------------------ loop
    async def run(self):
        """Never exits: errors are recorded and the next minute tries again."""
        while True:
            try:
                wait = await self.tick()
                self.last_error = None
            except FatalAuth as e:
                self.last_error = str(e)
                log.error("%s - polling paused for an hour", e)
                wait = 3600
            except Exception as e:  # network blip, ASX outage, bad payload
                self.last_error = f"{type(e).__name__}: {e}"
                log.exception("poll failed")
                wait = 60
            await asyncio.sleep(wait)

    async def tick(self):
        now = datetime.now(SYD)
        if self.day != now.date():
            self._reset(now.date())
        if self.paused:
            return 30
        state = (await self._get("/state")) or {}
        self.market_state = state.get("state_au", "unknown")

        if self.market_state in ACTIVE_STATES:
            await self.poll(now)
            nxt = (now + timedelta(minutes=1)).replace(second=2, microsecond=0)
            return max(5.0, (nxt - datetime.now(SYD)).total_seconds())
        if self.market_state == "Settled" and not self.final_done:
            await self.poll(now)              # picks up settlement prices
            self.final_done = True
        return 300 if self.market_state in ("Settled", "Closed") else 900

    async def poll(self, now):
        c = self.cur
        p = {"futures": MARKET}
        if c["ticker"].param():
            p["from"] = c["ticker"].param()
        tk = await self._get("/ticker", **p)
        self.ingest_ticker((tk or {}).get("data") or [])

        p = {"market": MARKET}
        if c["trades"].param():
            p["from"] = c["trades"].param()
        tr = await self._get("/trades", **p)
        self.ingest_trades((tr or {}).get("trades") or [])

        p = {"market": MARKET, "type": "message_board"}
        if c["messages"].param():
            p["from"] = c["messages"].param()
        ms = await self._get("/messages", **p)
        self.ingest_messages((ms or {}).get("data") or [])

        it = await self._get("/intraday", futures=MARKET)
        self.intraday = {r["code"]: r for r in (it or {}).get("data") or [] if r.get("code")}

        self.last_poll = datetime.now(SYD).isoformat(timespec="seconds")
        self.snapshot = self.build_snapshot(now)
        self._write(self.snapshot)

    # ------------------------------------------------------------------ ingest
    def ingest_ticker(self, data):
        msgs = list(reversed(data))                       # API sends newest first
        msgs.sort(key=lambda m: str(m.get("time", "")))   # stable: keeps same-second order
        msgs = [m for m in msgs if str(m.get("time", ""))[:8] == self.ds]
        new = self.cur["ticker"].take(msgs, lambda m: m["time"][8:14])
        self._append_raw(new)
        for m in new:
            code, s, typ = m.get("code"), _sod(m["time"][8:14]), m.get("type")
            if not code:
                continue
            if typ == "book":
                bsz, asz = _f(m.get("bid_size")), _f(m.get("ask_size"))
                bid = _f(m.get("bid")) if bsz else None       # R1: blank side = no order
                ask = _f(m.get("ask")) if asz else None
                self.books[code].append((s, bid or None, ask or None, bsz, asz))
            elif typ == "trade":
                self.trades[code].append((s, _f(m.get("price")), _f(m.get("volume")) or 0))
            elif typ == "settle":
                v = _f(m.get("settle"))
                if v:
                    self.settles[code] = v

    def ingest_trades(self, data):
        msgs = sorted(reversed(data), key=lambda m: str(m.get("time", "")))
        for m in self.cur["trades"].take(msgs, lambda m: str(m["time"])):
            if m.get("block") in (True, "true", "1", 1):
                self.blocks.append({"time": _fmt_t(m["time"]), "code": m.get("code"),
                                    "lots": _f(m.get("volume")), "price": _f(m.get("price"))})
        self.blocks = self.blocks[-MAX_EVENTS:]

    def ingest_messages(self, data):
        msgs = sorted(reversed(data), key=lambda m: str(m.get("time", "")))
        for m in self.cur["messages"].take(msgs, lambda m: str(m["time"])):
            self.rfqs.append({"time": _fmt_t(m["time"]), "message": str(m.get("message", ""))[:200]})
        self.rfqs = self.rfqs[-MAX_EVENTS:]

    # ------------------------------------------------------------------ metrics
    def build_snapshot(self, now):
        now_sod = now.hour * 3600 + now.minute * 60 + now.second
        end = min(max(now_sod, SESSION_OPEN), SESSION_CLOSE)
        elapsed = end - SESSION_OPEN
        block_lots = Counter()
        for b in self.blocks:
            block_lots[b["code"]] += b["lots"] or 0

        codes = set(self.books) | set(self.trades) | {
            c for c, r in self.intraday.items() if _f(r.get("volume"))}
        rows = []
        for code in sorted(codes):
            states = self.books.get(code, [])
            it = self.intraday.get(code, {})
            last, chg = _f(it.get("last")), _f(it.get("net_change"))
            prior_settle = (last - chg) if last is not None and chg is not None else None

            # time-weighted book over 10:00 -> now (R2); each state stands until the next
            two = one = 0.0
            spread_x = depth_x = 0.0
            for i, (s, bid, ask, bsz, asz) in enumerate(states):
                nxt = states[i + 1][0] if i + 1 < len(states) else end
                a, b = max(s, SESSION_OPEN), min(nxt, end)
                if b <= a:
                    continue
                dur = b - a
                if bid is not None and ask is not None and ask >= bid:
                    two += dur
                    spread_x += dur * (ask - bid)
                    depth_x += dur * ((bsz or 0) + (asz or 0)) / 2
                elif bid is not None or ask is not None:
                    one += dur
            cur = states[-1] if states else (None, None, None, None, None)

            # on-screen trades, signed against the book at the end of the previous second (R5)
            n = lots = buy = sell = excluded = 0
            sods = [st[0] for st in states]
            for s, px, vol in self.trades.get(code, []):
                if not px:
                    excluded += 1                       # $0 strip leg
                    continue
                if prior_settle and abs(px / prior_settle - 1) > OFF_MARKET:
                    excluded += 1                       # likely cancelled error trade
                    continue
                n += 1
                lots += vol
                k = _bisect_left(sods, s) - 1
                if k >= 0:
                    _, bid, ask, _, _ = states[k]
                    if ask is not None and abs(px - ask) < 1e-9:
                        buy += vol
                    elif bid is not None and abs(px - bid) < 1e-9:
                        sell += vol

            rows.append({
                "code": code,
                "bid": cur[1], "ask": cur[2], "bid_size": cur[3], "ask_size": cur[4],
                "spread": (cur[2] - cur[1]) if cur[1] is not None and cur[2] is not None else None,
                "two_sided_pct": round(100 * two / elapsed, 1) if elapsed > 0 else None,
                "one_sided_pct": round(100 * one / elapsed, 1) if elapsed > 0 else None,
                "spread_timewtd": round(spread_x / two, 4) if two else None,
                "depth_timewtd": round(depth_x / two, 2) if two else None,
                "book_msgs": len(states),
                "trades": n, "lots": lots, "buy_lots": buy, "sell_lots": sell,
                "unsigned_lots": lots - buy - sell, "excluded_trades": excluded,
                "block_lots": block_lots.get(code, 0),
                "last": last, "net_change": chg, "prior_settle": prior_settle,
                "settle": self.settles.get(code) or _f(it.get("settle")),
                "session_volume": _f(it.get("volume")),
                "open_interest": _f(it.get("open_interest")),
            })

        return {
            "meta": {
                "date": self.day.isoformat() if self.day else None,
                "last_poll": self.last_poll,
                "market_state": self.market_state,
                "session_elapsed_s": elapsed,
                "provisional": True,
                "settled": self.final_done or self.market_state == "Settled",
                "note": "Provisional. Final figures replace these after ASX's 07:30 finals.",
            },
            "contracts": rows,
            "blocks": self.blocks[-50:],
            "rfqs": self.rfqs[-50:],
        }

    def _append_raw(self, msgs):
        if not msgs or not self.dir:
            return
        self.dir.mkdir(parents=True, exist_ok=True)
        path = self.dir / "ticker_live.csv"
        new_file = not path.exists()
        stamp = datetime.now(SYD).isoformat(timespec="seconds")
        with open(path, "a", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=TICKER_COLUMNS, extrasaction="ignore")
            if new_file:
                w.writeheader()
            for m in msgs:
                w.writerow({**{k: m.get(k, "") for k in TICKER_COLUMNS[1:]}, "received_at": stamp})

    def _write(self, snap):
        self.dir.mkdir(parents=True, exist_ok=True)
        path = self.dir / "live.json"
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(snap, separators=(",", ":")), encoding="utf-8")
        os.replace(tmp, path)

    def health(self):
        return {"market_state": self.market_state, "last_poll": self.last_poll,
                "last_error": self.last_error, "paused_for_daily_build": self.paused}


def _fmt_t(hhmmss):
    t = str(hhmmss)
    return f"{t[0:2]}:{t[2:4]}:{t[4:6]}" if len(t) == 6 else t


def _bisect_left(a, x):
    lo, hi = 0, len(a)
    while lo < hi:
        mid = (lo + hi) // 2
        if a[mid] < x:
            lo = mid + 1
        else:
            hi = mid
    return lo

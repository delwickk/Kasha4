"""KASHA V2.1 - paper-only trading bot for Kalshi 15-minute BTC/ETH markets (FastAPI).

NO REAL ORDERS are ever placed. Sections, in order:
  1. Config (env vars)            5. Fees + paper ledger (record_trade / settle_row)
  2. Auth + database              6. Quote recorder (CSV export for backtesting)
  3. Market parsing               7. Scalp exits (take profit / stop loss / time lock)
  4. Scanner (Kalshi API)         8. Auto entry rule  9. Engine loop  10. HTTP routes
"""
import zlib, io, csv, os, json, sqlite3, time, threading, asyncio, secrets, math, statistics
from collections import deque
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_CEILING
from pathlib import Path
import httpx
from fastapi import FastAPI, HTTPException, Depends
from fastapi.responses import FileResponse, HTMLResponse, Response
from fastapi.security import HTTPBasic, HTTPBasicCredentials


def env_num(name, default, cast=float):
    try:
        return cast(os.getenv(name, str(default)))
    except ValueError:
        return cast(default)


APP_DIR = Path(__file__).resolve().parent
DB_PATH = os.getenv("DATABASE_PATH", str(APP_DIR / "data" / "kasha.db"))
BASE_URL = os.getenv("KALSHI_BASE_URL", "https://external-api.kalshi.com/trade-api/v2").rstrip("/")
USERNAME = os.getenv("DASHBOARD_USERNAME", "")
PASSWORD = os.getenv("DASHBOARD_PASSWORD", "")
REFRESH_SECONDS = max(30, env_num("REFRESH_SECONDS", 60, int))
MAX_PAGES = max(1, min(20, env_num("MAX_MARKET_PAGES", 8, int)))

# Series that hold the 15-minute crypto markets. Queried directly (fast, reliable);
# the old paginated text scan is kept as a fallback.
SERIES = [s.strip().upper() for s in os.getenv("SERIES_TICKERS", "KXBTC15M,KXETH15M").split(",") if s.strip()]

# Auto paper-trader settings (PAPER ONLY - nothing here can place a real order).
AUTO_DEFAULT = os.getenv("AUTO_TRADE", "false").strip().lower() in ("1", "true", "yes", "on")
AUTO_STAKE = Decimal(str(env_num("AUTO_STAKE_USD", 1.00)))        # max paper cost per trade
AUTO_MAX_OPEN = env_num("AUTO_MAX_OPEN", 3, int)                   # max simultaneous open paper trades
AUTO_MIN_PRICE = Decimal(str(env_num("AUTO_MIN_PRICE", 0.35)))     # entry price band
AUTO_MAX_PRICE = Decimal(str(env_num("AUTO_MAX_PRICE", 0.65)))
AUTO_MAX_SPREAD = Decimal(str(env_num("AUTO_MAX_SPREAD", 0.05)))   # skip wide markets
AUTO_MIN_SECONDS = env_num("AUTO_MIN_SECONDS_TO_CLOSE", 180, int)  # don't enter right before close
ADAPTIVE = os.getenv("ADAPTIVE", "true").strip().lower() in ("1", "true", "yes", "on")
ADAPTIVE_MIN_N = env_num("ADAPTIVE_MIN_TRADES", 30, int)  # settled trades in a (strategy, price bucket) before it can be judged
GATE_Z = env_num("GATE_Z", 1.0)                           # bucket must show mean net P&L/contract minus GATE_Z x std-error > 0
PROBE_EVERY = max(1, env_num("GATE_PROBE_EVERY", 5, int)) # blocked buckets still trade 1 in N markets so evidence keeps accruing

# ---- Risk limits (PAPER; designed to carry over to any live version) ----
PAPER_BANKROLL = env_num("PAPER_BANKROLL", 100.0)          # starting paper bankroll for NEW databases only
DAILY_LOSS_PCT = env_num("RISK_DAILY_LOSS_PCT", 0.05)      # stop new entries today if realized loss >= this share of equity
MAX_EXPOSURE_PCT = env_num("RISK_MAX_EXPOSURE_PCT", 0.50)  # max share of equity tied up in open primary trades
BREAKER_N = env_num("BREAKER_TRADES", 10, int)             # pause a strategy if its last N trades lose >= BREAKER_STAKES x stake
BREAKER_STAKES = env_num("BREAKER_STAKES", 2.0)
BREAKER_COOLDOWN = env_num("BREAKER_COOLDOWN_SECONDS", 1800, int)
PRIMARIES = ("auto", "late", "longshot")
AUTO_MAX_SECONDS = env_num("AUTO_MAX_SECONDS_TO_CLOSE", 1200, int) # ignore markets that aren't ~15-min windows

def env_bool(name, default):
    return os.getenv(name, str(default)).strip().lower() in ("1", "true", "yes", "on")


# ---- Extra paper strategies (run alongside the main one on the same markets, to compare) ----
# "late": late-window near-certain side (default ask 0.85-0.97), scalped with fee/volatility-aware exits.
# "longshot": cheap side (default 0.03-0.10) bought after an uptick, scalped for a bounce; no stop-loss (risk = stake).
# Starting values below are NOT tuned. They exist to record trades so the data can pick better ones.
LATE_ENABLED = env_bool("LATE_ENABLED", True)
LATE_MIN_PRICE = Decimal(str(env_num("LATE_MIN_PRICE", 0.85)))
LATE_MAX_PRICE = Decimal(str(env_num("LATE_MAX_PRICE", 0.97)))
LATE_MAX_SPREAD = Decimal(str(env_num("LATE_MAX_SPREAD", 0.03)))
LATE_MIN_SECONDS = env_num("LATE_MIN_SECONDS", 30, int)
LATE_MAX_SECONDS = env_num("LATE_MAX_SECONDS", 150, int)
LATE_STAKE = Decimal(str(env_num("LATE_STAKE_USD", 1.00)))
LATE_MAX_OPEN = env_num("LATE_MAX_OPEN", 2, int)
LONGSHOT_ENABLED = env_bool("LONGSHOT_ENABLED", True)
LONGSHOT_MIN_PRICE = Decimal(str(env_num("LONGSHOT_MIN_PRICE", 0.03)))
LONGSHOT_MAX_PRICE = Decimal(str(env_num("LONGSHOT_MAX_PRICE", 0.10)))
LONGSHOT_MAX_SPREAD = Decimal(str(env_num("LONGSHOT_MAX_SPREAD", 0.02)))
LONGSHOT_MIN_SECONDS = env_num("LONGSHOT_MIN_SECONDS", 30, int)
LONGSHOT_MAX_SECONDS = env_num("LONGSHOT_MAX_SECONDS", 300, int)
LONGSHOT_STAKE = Decimal(str(env_num("LONGSHOT_STAKE_USD", 1.00)))
LONGSHOT_MAX_OPEN = env_num("LONGSHOT_MAX_OPEN", 2, int)
LONGSHOT_MIN_UPTICK = Decimal(str(env_num("LONGSHOT_MIN_UPTICK", 0.01)))   # required rise in buy price; 0 disables
LONGSHOT_LOOKBACK_SECONDS = env_num("LONGSHOT_LOOKBACK_SECONDS", 60, int)
SCALP_SOURCES = {"auto": True, "late": True, "longshot": False}   # source -> stop-loss allowed

RECORD_QUOTES = os.getenv("RECORD_QUOTES", "true").strip().lower() in ("1", "true", "yes", "on")
RECORD_DAYS = env_num("RECORD_DAYS", 14, int)   # quote rows older than this are pruned

# ---- Scalp exits (paper only): take profit / stop loss / lock profit before the market ends ----
SCALP_ENABLED = os.getenv("SCALP_ENABLED", "true").strip().lower() in ("1", "true", "yes", "on")
EXIT_CHECK_SECONDS = max(5, env_num("EXIT_CHECK_SECONDS", 15, int))   # how often quotes are re-read
FEE_MULTIPLIER = Decimal(str(env_num("FEE_MULTIPLIER", 1.0)))          # Kalshi series fee multiplier (standard = 1)
TP_FEE_MULT = env_num("SCALP_TP_FEE_MULT", 2.0)     # take profit when net gain >= this x round-trip fees...
TP_VOL_MULT = env_num("SCALP_TP_VOL_MULT", 1.5)     # ...or >= this x expected move (volatility), whichever is larger
SL_FEE_MULT = env_num("SCALP_SL_FEE_MULT", 3.0)     # stop loss when net loss >= this x round-trip fees...
SL_VOL_MULT = env_num("SCALP_SL_VOL_MULT", 2.0)     # ...or >= this x expected move, whichever is larger (+ current spread)
VOL_HORIZON_SECONDS = env_num("SCALP_VOL_HORIZON_SECONDS", 300, int)   # window the volatility move is scaled to
LOCK_WINDOW_SECONDS = env_num("SCALP_LOCK_WINDOW_SECONDS", 120, int)   # in the last N seconds, bank any net profit
NO_EXIT_SECONDS = env_num("SCALP_NO_EXIT_SECONDS", 15, int)            # too close to expiry to sell: hold to settlement

app = FastAPI(title="KASHA V2", version="2.1.0")
security = HTTPBasic()
cache = {"markets": [], "last_scan": None, "scan_error": None, "pages": 0, "raw_count": 0, "method": None}
history = {}   # ticker -> deque of (ts, yes_bid, yes_ask)
engine = {"pause_until": {}, "breaker_reset": {}, "last_risk": {}, "last_tick": None, "error": None, "settled_last": 0, "log": deque(maxlen=30)}
scan_lock = threading.Lock()


def log(msg):
    engine["log"].appendleft(f"{datetime.now(timezone.utc).strftime('%H:%M:%S')}Z {msg}")


def auth(credentials: HTTPBasicCredentials = Depends(security)):
    if not USERNAME or not PASSWORD:
        raise HTTPException(status_code=503, detail="Dashboard login is not configured. Set DASHBOARD_USERNAME and DASHBOARD_PASSWORD in the service environment.")
    ok_user = secrets.compare_digest(credentials.username, USERNAME)
    ok_pass = secrets.compare_digest(credentials.password, PASSWORD)
    if not (ok_user and ok_pass):
        raise HTTPException(status_code=401, detail="Incorrect dashboard login.", headers={"WWW-Authenticate": "Basic"})
    return True


@contextmanager
def db():
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=20)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db():
    with db() as c:
        c.execute("""CREATE TABLE IF NOT EXISTS paper_trades (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ticker TEXT NOT NULL, title TEXT NOT NULL, side TEXT NOT NULL,
            entry_price REAL NOT NULL, contracts INTEGER NOT NULL,
            cost REAL NOT NULL, status TEXT NOT NULL DEFAULT 'open',
            outcome TEXT, pnl REAL, created_at TEXT NOT NULL, settled_at TEXT
        )""")
        cols = [r["name"] for r in c.execute("PRAGMA table_info(paper_trades)").fetchall()]
        if "source" not in cols:
            c.execute("ALTER TABLE paper_trades ADD COLUMN source TEXT NOT NULL DEFAULT 'manual'")
        for col, ddl in (("fee_entry", "REAL NOT NULL DEFAULT 0"), ("fee_exit", "REAL NOT NULL DEFAULT 0"),
                         ("exit_price", "REAL"), ("exit_reason", "TEXT")):
            if col not in cols:
                c.execute(f"ALTER TABLE paper_trades ADD COLUMN {col} {ddl}")
        c.execute("""CREATE TABLE IF NOT EXISTS quotes (
            id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL NOT NULL, ticker TEXT NOT NULL,
            yes_bid REAL, yes_ask REAL, last_price REAL, close_time TEXT
        )""")
        c.execute("CREATE INDEX IF NOT EXISTS idx_quotes_ticker_ts ON quotes(ticker, ts)")
        c.execute("""CREATE TABLE IF NOT EXISTS outcomes (
            ticker TEXT PRIMARY KEY, result TEXT NOT NULL, close_time TEXT, recorded_at TEXT NOT NULL
        )""")
        c.execute("""CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY, value TEXT NOT NULL
        )""")
        c.execute("INSERT OR IGNORE INTO settings(key,value) VALUES('bankroll',?)", (f"{PAPER_BANKROLL:.2f}",))
        c.execute("INSERT OR IGNORE INTO settings(key,value) VALUES('auto_trade',?)", ("1" if AUTO_DEFAULT else "0",))


def auto_enabled():
    with db() as c:
        r = c.execute("SELECT value FROM settings WHERE key='auto_trade'").fetchone()
    return bool(r and r[0] == "1")


def kalshi_fee(contracts, price):
    """Taker fee = round up to the next cent of multiplier x 0.07 x C x P x (1-P) (Kalshi fee schedule)."""
    p = Decimal(str(price))
    raw = FEE_MULTIPLIER * Decimal("0.07") * Decimal(contracts) * p * (Decimal(1) - p)
    return float(raw.quantize(Decimal("0.01"), rounding=ROUND_CEILING))


def dec(v):
    try:
        return Decimal(str(v))
    except (InvalidOperation, TypeError):
        return None


def parse_ts(s):
    try:
        return datetime.fromisoformat(str(s).replace("Z", "+00:00")).timestamp()
    except Exception:
        return None


def text_of(m):
    return " ".join(str(m.get(k) or "") for k in (
        "ticker", "event_ticker", "title", "subtitle", "yes_sub_title", "no_sub_title"
    )).lower()


def is_target(m):
    s = text_of(m)
    has_asset = any(x in s for x in ("bitcoin", " btc", "btc-", "ethereum", " ether", " eth", "eth-"))
    has_window = any(x in s for x in ("15 minute", "15-minute", "15 min", "15m", "quarter-hour"))
    return has_asset and has_window


def normalize_market(m):
    ticker = m.get("ticker") or ""
    title = m.get("title") or m.get("subtitle") or ticker
    yes_bid = dec(m.get("yes_bid_dollars"))
    yes_ask = dec(m.get("yes_ask_dollars"))
    last = dec(m.get("last_price_dollars"))
    # Some older responses expose integer-cent fields.
    if yes_bid is None and m.get("yes_bid") is not None:
        yes_bid = dec(m.get("yes_bid")) / Decimal(100)
    if yes_ask is None and m.get("yes_ask") is not None:
        yes_ask = dec(m.get("yes_ask")) / Decimal(100)
    if last is None and m.get("last_price") is not None:
        last = dec(m.get("last_price")) / Decimal(100)
    close = m.get("close_time") or m.get("expected_expiration_time")
    return {
        "ticker": ticker, "title": title, "status": m.get("status", "unknown"),
        "yes_bid": float(yes_bid) if yes_bid is not None else None,
        "yes_ask": float(yes_ask) if yes_ask is not None else None,
        "last_price": float(last) if last is not None else None,
        "volume": m.get("volume_24h_fp") or m.get("volume_24h") or m.get("volume"),
        "close_time": close, "updated_at": m.get("updated_time"),
        "market_url": "https://kalshi.com/markets/" + ticker if ticker else None
    }


async def get_json(client, path, params=None):
    r = await client.get(BASE_URL + path, params=params, timeout=18)
    r.raise_for_status()
    return r.json()


async def scan_markets():
    if not scan_lock.acquire(blocking=False):
        return cache
    pages, raw, matches, cursor, method = 0, 0, {}, None, "series"
    try:
        async with httpx.AsyncClient(headers={"User-Agent": "KASHA-V2/2.1"}) as client:
            # 1) Direct series query for the 15-minute crypto markets.
            for s in SERIES:
                payload = await get_json(client, "/markets", {"series_ticker": s, "status": "open", "limit": 200})
                batch = payload.get("markets")
                if not isinstance(batch, list):
                    raise ValueError("Kalshi response did not contain a markets list.")
                raw += len(batch)
                pages += 1
                for m in batch:
                    if isinstance(m, dict) and m.get("ticker"):
                        matches[m["ticker"]] = normalize_market(m)
            # 2) Fallback: paginate the whole open feed and text-match (old behavior).
            if not matches:
                method = "text-scan"
                while pages < MAX_PAGES:
                    params = {"status": "open", "limit": 1000}
                    if cursor:
                        params["cursor"] = cursor
                    payload = await get_json(client, "/markets", params)
                    batch = payload.get("markets")
                    if not isinstance(batch, list):
                        raise ValueError("Kalshi response did not contain a markets list.")
                    raw += len(batch)
                    pages += 1
                    for m in batch:
                        if isinstance(m, dict) and is_target(m) and m.get("ticker"):
                            matches[m["ticker"]] = normalize_market(m)
                    cursor = payload.get("cursor") or ""
                    if not cursor:
                        break
        cache.update({
            "markets": list(matches.values()), "last_scan": datetime.now(timezone.utc).isoformat(),
            "scan_error": None, "pages": pages, "raw_count": raw, "method": method
        })
    except httpx.HTTPStatusError as e:
        cache["scan_error"] = f"Kalshi returned HTTP {e.response.status_code}."
        cache["last_scan"] = datetime.now(timezone.utc).isoformat()
    except httpx.RequestError as e:
        cache["scan_error"] = f"Could not reach Kalshi: {type(e).__name__}."
        cache["last_scan"] = datetime.now(timezone.utc).isoformat()
    except Exception as e:
        cache["scan_error"] = f"Scanner error: {str(e)[:220]}"
        cache["last_scan"] = datetime.now(timezone.utc).isoformat()
    finally:
        scan_lock.release()
    return cache


# ---------- paper ledger helpers ----------

def record_trade(c, ticker, title, side, price, contracts, source):
    """Insert a paper trade and debit the paper bankroll. Raises ValueError if unaffordable."""
    bankroll = float(c.execute("SELECT value FROM settings WHERE key='bankroll'").fetchone()[0])
    cost = float(price * contracts)
    fee = kalshi_fee(contracts, price)
    if cost + fee > bankroll:
        raise ValueError("Paper trade cost (including fees) exceeds the available paper bankroll.")
    c.execute("UPDATE settings SET value=? WHERE key='bankroll'", (str(round(bankroll - cost - fee, 2)),))
    c.execute("""INSERT INTO paper_trades(ticker,title,side,entry_price,contracts,cost,created_at,source,fee_entry)
                 VALUES(?,?,?,?,?,?,?,?,?)""",
              (ticker, str(title or ticker)[:240], side, float(price), contracts, cost,
               datetime.now(timezone.utc).isoformat(), source, fee))
    return cost


def settle_row(c, row, outcome):
    won = row["side"] == outcome
    payout = float(row["contracts"]) if won else 0.0
    pnl = round(payout - row["cost"] - (row["fee_entry"] or 0), 2)
    bankroll = float(c.execute("SELECT value FROM settings WHERE key='bankroll'").fetchone()[0])
    c.execute("UPDATE settings SET value=? WHERE key='bankroll'", (str(round(bankroll + payout, 2)),))
    c.execute("UPDATE paper_trades SET status='settled', outcome=?, pnl=?, settled_at=? WHERE id=?",
              (outcome, pnl, datetime.now(timezone.utc).isoformat(), row["id"]))
    return pnl


async def settle_open_trades():
    """Settle open paper trades whose Kalshi market has a published YES/NO result."""
    with db() as c:
        rows = c.execute("SELECT * FROM paper_trades WHERE status='open'").fetchall()
    now = time.time()
    live = {m["ticker"] for m in cache["markets"] if (parse_ts(m.get("close_time")) or 0) > now}
    tickers = sorted({r["ticker"] for r in rows if r["ticker"] not in live})[:50]
    if not tickers:
        return 0
    results = {}
    async with httpx.AsyncClient(headers={"User-Agent": "KASHA-V2/2.1"}) as client:
        for t in tickers:
            try:
                p = await get_json(client, f"/markets/{t}")
                res = str((p.get("market") or {}).get("result") or "").lower()
                if res in ("yes", "no"):
                    results[t] = res.upper()
            except Exception:
                continue  # unknown ticker / transient error: leave open, retry next tick
    n = 0
    with db() as c:
        for r in rows:
            outcome = results.get(r["ticker"])
            if not outcome:
                continue
            fresh = c.execute("SELECT * FROM paper_trades WHERE id=? AND status='open'", (r["id"],)).fetchone()
            if fresh:
                pnl = settle_row(c, fresh, outcome)
                n += 1
                log(f"SETTLED #{r['id']} {r['ticker']} result={outcome} pnl={pnl:+.2f}")
    return n


# ---------- quote recorder (data for backtesting) ----------

def record_quotes():
    """Save every scanned quote (once per scan) so strategies can be replayed offline later."""
    stamp = cache.get("last_scan")
    if not RECORD_QUOTES or not stamp or engine.get("rec_stamp") == stamp or cache.get("scan_error"):
        return
    engine["rec_stamp"] = stamp
    now = time.time()
    rows = [(now, m["ticker"], m.get("yes_bid"), m.get("yes_ask"), m.get("last_price"), m.get("close_time"))
            for m in cache["markets"]]
    with db() as c:
        c.executemany("INSERT INTO quotes(ts,ticker,yes_bid,yes_ask,last_price,close_time) VALUES(?,?,?,?,?,?)", rows)
        if now - engine.get("pruned_at", 0) > 3600:
            c.execute("DELETE FROM quotes WHERE ts < ?", (now - RECORD_DAYS * 86400,))
            engine["pruned_at"] = now


async def record_outcomes():
    """Fetch Kalshi's final YES/NO result for recorded markets that have closed (max 10 per tick)."""
    if not RECORD_QUOTES:
        return
    now = time.time()
    with db() as c:
        cand = c.execute("""SELECT ticker, MAX(close_time) ct FROM quotes
                            WHERE ticker NOT IN (SELECT ticker FROM outcomes) GROUP BY ticker""").fetchall()
    due = [r for r in cand if (parse_ts(r["ct"]) or now + 1) < now - 30][:10]
    if not due:
        return
    found = []
    async with httpx.AsyncClient(headers={"User-Agent": "KASHA-V2/2.1"}) as client:
        for r in due:
            try:
                p = await get_json(client, f"/markets/{r['ticker']}")
                res = str((p.get("market") or {}).get("result") or "").lower()
                if res in ("yes", "no"):
                    found.append((r["ticker"], res.upper(), r["ct"], datetime.now(timezone.utc).isoformat()))
            except Exception:
                continue
    if found:
        with db() as c:
            c.executemany("INSERT OR IGNORE INTO outcomes(ticker,result,close_time,recorded_at) VALUES(?,?,?,?)", found)


def _csv_response(query, headers, filename):
    with db() as c:
        rows = c.execute(query).fetchall()
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(headers)
    w.writerows([tuple(r) for r in rows])
    return Response(buf.getvalue(), media_type="text/csv",
                    headers={"Content-Disposition": f"attachment; filename={filename}"})


# ---------- scalp exits ----------

def update_history():
    stamp = cache.get("last_scan")
    if not stamp or engine.get("hist_stamp") == stamp or cache.get("scan_error"):
        return
    engine["hist_stamp"] = stamp
    now = time.time()
    live = set()
    for m in cache["markets"]:
        live.add(m["ticker"])
        h = history.setdefault(m["ticker"], deque(maxlen=60))
        h.append((now, m.get("yes_bid"), m.get("yes_ask")))
    for t in list(history):
        if t not in live:
            del history[t]


def exit_price_for(side, bid, ask):
    """What a paper sale would realistically fetch: sell YES at the bid, sell NO at 1 - YES ask."""
    if side == "YES":
        return bid if bid and bid > 0 else None
    return round(1 - ask, 4) if ask is not None and ask < 1 else None


def side_volatility(ticker, side):
    """Std-dev of tick-to-tick changes of the held side's exit price, and the average tick spacing."""
    h = history.get(ticker)
    if not h or len(h) < 7:
        return None, None
    px = [exit_price_for(side, b, a) for _, b, a in h]
    diffs = [y - x for x, y in zip(px, px[1:]) if x is not None and y is not None]
    if len(diffs) < 6:
        return None, None
    spacing = (h[-1][0] - h[0][0]) / (len(h) - 1)
    return statistics.pstdev(diffs), max(spacing, 1.0)


def scalp_tick():
    if not SCALP_ENABLED:
        return 0
    now, exits = time.time(), 0
    quotes = {m["ticker"]: m for m in cache["markets"]}
    with db() as c:
        rows = c.execute("SELECT * FROM paper_trades WHERE status='open' AND source IN ('auto','late','longshot')").fetchall()
        for r in rows:
            m = quotes.get(r["ticker"])
            ct = parse_ts(m.get("close_time")) if m else None
            if not m or ct is None:
                continue  # not quoted: wait for settlement
            left = ct - now
            if left <= NO_EXIT_SECONDS:
                continue  # too close to expiry: hold to settlement
            bid, ask = m.get("yes_bid"), m.get("yes_ask")
            px = exit_price_for(r["side"], bid, ask)
            if px is None or px <= 0.01:
                continue  # no usable bid: can't realistically sell
            n = r["contracts"]
            fee_in, fee_out = (r["fee_entry"] or 0), kalshi_fee(n, px)
            net_total = px * n - r["cost"] - fee_in - fee_out
            net_pc = net_total / n
            fee_rt_pc = (fee_in + fee_out) / n
            sigma, spacing = side_volatility(r["ticker"], r["side"])
            move = 0.0
            if sigma is not None:
                horizon_ticks = max(1.0, min(left, VOL_HORIZON_SECONDS) / spacing)
                move = sigma * math.sqrt(horizon_ticks)
            spread = (ask - bid) if (ask is not None and bid is not None) else 0.0
            tp = max(TP_FEE_MULT * fee_rt_pc, TP_VOL_MULT * move)
            sl = max(SL_FEE_MULT * fee_rt_pc, SL_VOL_MULT * move) + spread
            reason = None
            if net_pc >= tp:
                reason = "take_profit"
            elif SCALP_SOURCES.get(r["source"], True) and net_pc <= -sl:
                reason = "stop_loss"
            elif left <= LOCK_WINDOW_SECONDS and net_pc > 0:
                reason = "time_lock"
            if not reason:
                continue
            bankroll = float(c.execute("SELECT value FROM settings WHERE key='bankroll'").fetchone()[0])
            c.execute("UPDATE settings SET value=? WHERE key='bankroll'", (str(round(bankroll + px * n - fee_out, 2)),))
            c.execute("""UPDATE paper_trades SET status='settled', outcome='EXIT', pnl=?, settled_at=?,
                         exit_price=?, fee_exit=?, exit_reason=? WHERE id=?""",
                      (round(net_total, 2), datetime.now(timezone.utc).isoformat(), px, fee_out, reason, r["id"]))
            exits += 1
            log(f"EXIT[{r['source']}] {reason} #{r['id']} {r['ticker']} {r['side']} sold@{px:.2f} net={net_total:+.2f} "
                f"(fees {fee_in + fee_out:.2f}, tp {tp:.3f}/sl {sl:.3f} per contract, {int(left)}s left)")
    return exits


# ---------- auto paper trader ----------

def pick_entry(m):
    """Placeholder rule to exercise the pipeline: take the favorite side at a realistic fill
    (buy YES at the ask, or buy NO at 1 - YES bid). It claims NO edge. Returns (side, price) or (None, reason)."""
    bid, ask = m.get("yes_bid"), m.get("yes_ask")
    if bid is None or ask is None or bid <= 0 or ask >= 1 or ask <= 0:
        return None, "no two-sided quote"
    bid, ask = Decimal(str(bid)), Decimal(str(ask))
    if ask - bid > AUTO_MAX_SPREAD:
        return None, f"spread {ask - bid} too wide"
    if (bid + ask) / 2 >= Decimal("0.5"):
        side, price = "YES", ask
    else:
        side, price = "NO", Decimal(1) - bid
    if not (AUTO_MIN_PRICE <= price <= AUTO_MAX_PRICE):
        return None, f"{side} price {price} outside {AUTO_MIN_PRICE}-{AUTO_MAX_PRICE}"
    return (side, price), None


def _bucket(price):
    return int(float(price) * 10 + 1e-9)


def gate_blocks(c, source, price):
    """Statistical gate: once a (strategy, 0.10 price bucket) has enough settled trades, trade it only if
    mean net P&L/contract minus GATE_Z x std-error is positive. Fees are already inside pnl."""
    if not ADAPTIVE:
        return False
    rows = c.execute("""SELECT pnl, contracts FROM paper_trades WHERE source=? AND status='settled'
                        AND pnl IS NOT NULL AND CAST(entry_price*10+0.000000001 AS INTEGER)=?""",
                     (source, _bucket(price))).fetchall()
    n = len(rows)
    if n < ADAPTIVE_MIN_N:
        return False
    xs = [r["pnl"] / r["contracts"] for r in rows]
    mean = statistics.fmean(xs)
    se = statistics.stdev(xs) / math.sqrt(n) if n > 1 else 0.0
    return mean - GATE_Z * se <= 0


def probe_allowed(ticker):
    """Deterministic 1-in-N sample so a blocked bucket can still prove itself later."""
    return zlib.crc32(ticker.encode()) % PROBE_EVERY == 0


def risk_block(c, source, stake):
    """Reason new entries are not allowed right now (daily loss cap, exposure cap, circuit breaker), else None."""
    now = time.time()
    if engine["pause_until"].get(source, 0) > now:
        return f"{source} paused by circuit breaker for {int(engine['pause_until'][source] - now)}s"
    bank = float(c.execute("SELECT value FROM settings WHERE key='bankroll'").fetchone()[0])
    open_all = c.execute("SELECT COALESCE(SUM(cost),0) FROM paper_trades WHERE status='open'").fetchone()[0]
    equity = bank + open_all
    marks = ",".join("?" * len(PRIMARIES))
    day_start = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0).isoformat()
    pnl_today = c.execute(f"SELECT COALESCE(SUM(pnl),0) FROM paper_trades WHERE status='settled' "
                          f"AND settled_at >= ? AND source IN ({marks})", (day_start, *PRIMARIES)).fetchone()[0]
    if pnl_today <= -DAILY_LOSS_PCT * equity:
        return f"daily loss cap reached ({pnl_today:+.2f})"
    open_primary = c.execute(f"SELECT COALESCE(SUM(cost),0) FROM paper_trades WHERE status='open' "
                             f"AND source IN ({marks})", PRIMARIES).fetchone()[0]
    if open_primary + float(stake) > MAX_EXPOSURE_PCT * equity:
        return f"exposure cap reached (${open_primary:.2f} open)"
    since = engine["breaker_reset"].get(source, "")
    last = c.execute("SELECT pnl FROM paper_trades WHERE source=? AND status='settled' AND pnl IS NOT NULL "
                     "AND settled_at > ? ORDER BY settled_at DESC LIMIT ?", (source, since, BREAKER_N)).fetchall()
    if len(last) >= BREAKER_N and sum(r["pnl"] for r in last) <= -BREAKER_STAKES * float(stake):
        engine["pause_until"][source] = now + BREAKER_COOLDOWN
        engine["breaker_reset"][source] = datetime.now(timezone.utc).isoformat()
        return f"{source} circuit breaker tripped (last {BREAKER_N} trades {sum(r['pnl'] for r in last):+.2f})"
    return None


def note_risk(source, reason):
    """Log a risk block once per change instead of every tick."""
    if engine["last_risk"].get(source) != reason:
        engine["last_risk"][source] = reason
        if reason:
            log(f"RISK[{source}] {reason}: no new entries")


def enter_with_control(c, ticker, title, side, price, contracts, source):
    """Primary paper entry plus an identical hold-to-settlement control (source '<name>_hold') for A/B comparison."""
    cost = record_trade(c, ticker, title, side, price, contracts, source)
    try:
        record_trade(c, ticker, title, side, price, contracts, source + "_hold")
    except ValueError:
        log(f"control for {source} {ticker} skipped: not enough paper bankroll")
    return cost


def auto_trade_tick():
    placed = 0
    now = time.time()
    with db() as c:
        open_n = c.execute("SELECT COUNT(*) FROM paper_trades WHERE status='open' AND source='auto'").fetchone()[0]
        reason = risk_block(c, "auto", AUTO_STAKE)
        note_risk("auto", reason)
        if reason:
            return 0
        for m in cache["markets"]:
            if open_n >= AUTO_MAX_OPEN:
                break
            t = m["ticker"]
            if str(m.get("status", "")).lower() not in ("open", "active"):
                continue
            ct = parse_ts(m.get("close_time"))
            if ct is None:
                continue
            left = ct - now
            if left < AUTO_MIN_SECONDS or left > AUTO_MAX_SECONDS:
                continue
            if c.execute("SELECT 1 FROM paper_trades WHERE ticker=? AND source='auto'", (t,)).fetchone():
                continue
            pick, why = pick_entry(m)
            if not pick:
                log(f"skip {t}: {why}")
                continue
            side, price = pick
            if gate_blocks(c, "auto", price) and not probe_allowed(t):
                continue
            contracts = int(AUTO_STAKE // price)
            if contracts < 1:
                log(f"skip {t}: stake {AUTO_STAKE} < price {price}")
                continue
            try:
                cost = enter_with_control(c, t, m["title"], side, price, contracts, "auto")
            except ValueError as e:
                log(f"skip {t}: {e}")
                break
            open_n += 1
            placed += 1
            log(f"AUTO paper {side} x{contracts} {t} @ {price} (cost ${cost:.2f})")
    return placed


# ---------- extra strategies: late-window + longshot bounce ----------

def entry_price_for(side, bid, ask):
    """What buying the side would cost: YES at the ask, NO at 1 - YES bid."""
    if side == "YES":
        return ask if ask is not None and 0 < ask < 1 else None
    return round(1 - bid, 4) if bid is not None and 0 < bid < 1 else None


def buy_price_rise(ticker, side, now, lookback):
    """Rise in the side's buy price over ~the lookback window, or None if there isn't enough history."""
    h = history.get(ticker)
    if not h:
        return None
    cur = entry_price_for(side, h[-1][1], h[-1][2])
    for ts, b, a in h:                      # oldest sample inside the window
        if now - ts <= lookback:
            old = entry_price_for(side, b, a)
            if old is None or cur is None or (now - ts) < lookback * 0.5:
                return None
            return cur - old
    return None


def pick_late(m, now):
    bid, ask = m.get("yes_bid"), m.get("yes_ask")
    if bid is None or ask is None or Decimal(str(ask)) - Decimal(str(bid)) > LATE_MAX_SPREAD:
        return None
    for side in ("YES", "NO"):
        p = entry_price_for(side, bid, ask)
        if p is not None and LATE_MIN_PRICE <= Decimal(str(p)) <= LATE_MAX_PRICE:
            return side, Decimal(str(p))
    return None


def pick_longshot(m, now):
    bid, ask = m.get("yes_bid"), m.get("yes_ask")
    if bid is None or ask is None or Decimal(str(ask)) - Decimal(str(bid)) > LONGSHOT_MAX_SPREAD:
        return None
    for side in ("YES", "NO"):
        p = entry_price_for(side, bid, ask)
        if p is None or not (LONGSHOT_MIN_PRICE <= Decimal(str(p)) <= LONGSHOT_MAX_PRICE):
            continue
        if LONGSHOT_MIN_UPTICK > 0:
            rise = buy_price_rise(m["ticker"], side, now, LONGSHOT_LOOKBACK_SECONDS)
            if rise is None or Decimal(str(rise)) < LONGSHOT_MIN_UPTICK:
                continue
        return side, Decimal(str(p))
    return None


def strategy_entries_tick():
    now, placed = time.time(), 0
    cfgs = []
    if LATE_ENABLED:
        cfgs.append(("late", pick_late, LATE_MIN_SECONDS, LATE_MAX_SECONDS, LATE_STAKE, LATE_MAX_OPEN))
    if LONGSHOT_ENABLED:
        cfgs.append(("longshot", pick_longshot, LONGSHOT_MIN_SECONDS, LONGSHOT_MAX_SECONDS, LONGSHOT_STAKE, LONGSHOT_MAX_OPEN))
    with db() as c:
        for src, picker, lo, hi, stake, max_open in cfgs:
            reason = risk_block(c, src, stake)
            note_risk(src, reason)
            if reason:
                continue
            open_n = c.execute("SELECT COUNT(*) FROM paper_trades WHERE status='open' AND source=?", (src,)).fetchone()[0]
            for m in cache["markets"]:
                if open_n >= max_open:
                    break
                if str(m.get("status", "")).lower() not in ("open", "active"):
                    continue
                ct = parse_ts(m.get("close_time"))
                if ct is None or not (lo <= ct - now <= hi):
                    continue
                if c.execute("SELECT 1 FROM paper_trades WHERE ticker=? AND source=?", (m["ticker"], src)).fetchone():
                    continue
                pick = picker(m, now)
                if not pick:
                    continue
                side, price = pick
                if gate_blocks(c, src, price) and not probe_allowed(m["ticker"]):
                    continue
                contracts = int(stake // price)
                if contracts < 1:
                    continue
                try:
                    cost = enter_with_control(c, m["ticker"], m["title"], side, price, contracts, src)
                except ValueError as e:
                    log(f"skip[{src}] {m['ticker']}: {e}")
                    break
                open_n += 1
                placed += 1
                log(f"ENTER[{src}] paper {side} x{contracts} {m['ticker']} @ {price} (cost ${cost:.2f}, {int(ct - now)}s left)")
    return placed


async def engine_loop():
    await asyncio.sleep(3)
    while True:
        try:
            await scan_markets()
            update_history()
            record_quotes()
            await record_outcomes()
            engine["settled_last"] = await settle_open_trades()
            scalp_tick()
            if auto_enabled():
                auto_trade_tick()
                strategy_entries_tick()
            engine["last_tick"] = datetime.now(timezone.utc).isoformat()
            engine["error"] = None
        except Exception as e:
            engine["error"] = f"{type(e).__name__}: {str(e)[:200]}"
            log(f"engine error: {engine['error']}")
        await asyncio.sleep(EXIT_CHECK_SECONDS)


@app.on_event("startup")
async def startup():
    init_db()
    asyncio.create_task(engine_loop())


# ---------- routes ----------

def _last_scan_epoch():
    try:
        return datetime.fromisoformat(cache["last_scan"]).timestamp()
    except Exception:
        return 0


@app.get("/")
def home():
    page = APP_DIR / "static" / "index.html"
    if page.exists():            # optional external copy wins if present
        return FileResponse(page)
    return HTMLResponse(INDEX_HTML)  # otherwise serve the dashboard embedded below (no static folder needed)


@app.get("/health")
def health():
    return {"ok": True, "app": "KASHA V2"}


def _auto_info():
    return {"enabled": auto_enabled(), "stake_usd": float(AUTO_STAKE), "max_open": AUTO_MAX_OPEN,
            "price_band": [float(AUTO_MIN_PRICE), float(AUTO_MAX_PRICE)], "max_spread": float(AUTO_MAX_SPREAD),
            "strategies": {"late": LATE_ENABLED, "longshot": LONGSHOT_ENABLED},
            "risk": {"daily_loss_pct": DAILY_LOSS_PCT, "max_exposure_pct": MAX_EXPOSURE_PCT,
                     "breaker_trades": BREAKER_N, "breaker_stakes": BREAKER_STAKES, "gate_min_trades": ADAPTIVE_MIN_N,
                     "paused_for_seconds": {k: max(0, int(v - time.time())) for k, v in engine["pause_until"].items()}},
            "scalp": {"enabled": SCALP_ENABLED, "check_seconds": EXIT_CHECK_SECONDS, "lock_window_seconds": LOCK_WINDOW_SECONDS,
                      "tp_fee_mult": TP_FEE_MULT, "tp_vol_mult": TP_VOL_MULT, "sl_fee_mult": SL_FEE_MULT, "sl_vol_mult": SL_VOL_MULT},
            "last_tick": engine["last_tick"], "engine_error": engine["error"], "log": list(engine["log"])}


@app.get("/api/status")
async def status(_=Depends(auth)):
    if not cache["last_scan"] or (time.time() - _last_scan_epoch() > REFRESH_SECONDS):
        await scan_markets()
    with db() as c:
        bankroll = float(c.execute("SELECT value FROM settings WHERE key='bankroll'").fetchone()[0])
        trades = c.execute("SELECT status, COUNT(*) n FROM paper_trades GROUP BY status").fetchall()
        closed = c.execute("SELECT COALESCE(SUM(pnl),0) p FROM paper_trades WHERE status='settled'").fetchone()["p"]
        total = c.execute("SELECT COUNT(*) n FROM paper_trades").fetchone()["n"]
    return {
        "app": "KASHA V2", "mode": "PAPER ONLY", "base_url": BASE_URL,
        "bankroll": bankroll, "realized_pnl": float(closed or 0), "trade_count": total,
        "open_trades": sum(x["n"] for x in trades if x["status"] == "open"),
        "scanner": {k: cache[k] for k in ("last_scan", "scan_error", "pages", "raw_count", "method")},
        "market_count": len(cache["markets"]), "refresh_seconds": REFRESH_SECONDS,
        "auto": _auto_info()
    }


@app.get("/api/markets")
async def markets(_=Depends(auth)):
    if not cache["last_scan"] or time.time() - _last_scan_epoch() > REFRESH_SECONDS:
        await scan_markets()
    return {"markets": cache["markets"], "error": cache["scan_error"], "last_scan": cache["last_scan"],
            "pages_scanned": cache["pages"], "raw_markets_scanned": cache["raw_count"]}


@app.post("/api/scan")
async def scan(_=Depends(auth)):
    await scan_markets()
    return {"markets": cache["markets"], "error": cache["scan_error"], "last_scan": cache["last_scan"],
            "pages_scanned": cache["pages"], "raw_markets_scanned": cache["raw_count"]}


@app.get("/api/trades")
def trades(_=Depends(auth)):
    with db() as c:
        rows = c.execute("SELECT * FROM paper_trades ORDER BY id DESC LIMIT 100").fetchall()
    return {"trades": [dict(r) for r in rows]}


@app.get("/api/auto")
def auto_get(_=Depends(auth)):
    return _auto_info()


@app.post("/api/auto")
def auto_set(payload: dict, _=Depends(auth)):
    on = bool(payload.get("enabled"))
    with db() as c:
        c.execute("UPDATE settings SET value=? WHERE key='auto_trade'", ("1" if on else "0",))
    log(f"auto paper-trading {'ENABLED' if on else 'DISABLED'}")
    return _auto_info()


@app.post("/api/paper/trades")
def create_trade(payload: dict, _=Depends(auth)):
    ticker = str(payload.get("ticker") or "").strip()
    side = str(payload.get("side") or "").upper()
    price = dec(payload.get("entry_price"))
    contracts = payload.get("contracts")
    if not ticker or side not in ("YES", "NO") or price is None or not (Decimal("0.01") <= price <= Decimal("0.99")):
        raise HTTPException(400, "Enter a ticker, YES/NO side, and a price between 0.01 and 0.99.")
    if not isinstance(contracts, int) or contracts < 1 or contracts > 10000:
        raise HTTPException(400, "Contracts must be a whole number from 1 to 10000.")
    try:
        with db() as c:
            cost = record_trade(c, ticker, payload.get("title"), side, price, contracts, "manual")
    except ValueError as e:
        raise HTTPException(400, str(e))
    return {"ok": True, "paper_cost": cost, "message": "Simulated paper position recorded. No order was sent to Kalshi."}


@app.post("/api/paper/settle/{trade_id}")
def settle_trade(trade_id: int, payload: dict, _=Depends(auth)):
    outcome = str(payload.get("outcome") or "").upper()
    if outcome not in ("YES", "NO"):
        raise HTTPException(400, "Outcome must be YES or NO.")
    with db() as c:
        row = c.execute("SELECT * FROM paper_trades WHERE id=? AND status='open'", (trade_id,)).fetchone()
        if not row:
            raise HTTPException(404, "Open paper trade not found.")
        pnl = settle_row(c, row, outcome)
    return {"ok": True, "pnl": pnl, "message": "Paper result recorded. Settlement is simulated."}


def _metrics(group):
    n = len(group)
    if not n:
        return {"settled": 0}
    wins = sum(1 for r in group if (r["pnl"] or 0) > 0)
    contracts = sum(r["contracts"] for r in group)
    avg_entry = sum(r["entry_price"] * r["contracts"] for r in group) / contracts
    pnl = sum(r["pnl"] or 0 for r in group)
    return {"settled": n, "win_rate": round(wins / n, 3), "avg_entry_price": round(avg_entry, 3),
            "break_even_win_rate": round(avg_entry, 3), "pnl": round(pnl, 2),
            "pnl_per_contract": round(pnl / contracts, 3),
            "note": "Under ~200 settled trades this is mostly noise. P&L includes Kalshi taker fees."}


@app.get("/api/stats")
def stats(_=Depends(auth)):
    """Win rate vs break-even. Buying at price p only pays long-run if win rate > p (before fees)."""
    with db() as c:
        rows = c.execute("SELECT * FROM paper_trades WHERE status='settled'").fetchall()
    out = {"all": _metrics(rows), "auto": _metrics([r for r in rows if r["source"] == "auto"]),
           "manual": _metrics([r for r in rows if r["source"] == "manual"])}
    out["by_strategy"] = {src: _metrics([r for r in rows if r["source"] == src]) for src in sorted({r["source"] for r in rows})}
    by = {}
    for r in rows:
        k = f"{r['source']}:{r['exit_reason'] or 'settlement'}"
        d = by.setdefault(k, {"n": 0, "pnl": 0.0})
        d["n"] += 1
        d["pnl"] = round(d["pnl"] + (r["pnl"] or 0), 2)
    out["by_exit"] = by
    return out


@app.get("/api/export/quotes.csv")
def export_quotes(_=Depends(auth)):
    return _csv_response("SELECT ts,ticker,yes_bid,yes_ask,last_price,close_time FROM quotes ORDER BY ts",
                         ["ts_epoch", "ticker", "yes_bid", "yes_ask", "last_price", "close_time"], "kasha_quotes.csv")


@app.get("/api/export/outcomes.csv")
def export_outcomes(_=Depends(auth)):
    return _csv_response("SELECT ticker,result,close_time,recorded_at FROM outcomes ORDER BY close_time",
                         ["ticker", "result", "close_time", "recorded_at"], "kasha_outcomes.csv")


@app.get("/api/export/trades.csv")
def export_trades(_=Depends(auth)):
    return _csv_response("""SELECT id,ticker,side,entry_price,contracts,cost,fee_entry,fee_exit,exit_price,exit_reason,
                            outcome,pnl,source,created_at,settled_at FROM paper_trades ORDER BY id""",
                         ["id", "ticker", "side", "entry_price", "contracts", "cost", "fee_entry", "fee_exit",
                          "exit_price", "exit_reason", "outcome", "pnl", "source", "created_at", "settled_at"],
                         "kasha_trades.csv")


@app.get("/api/config")
def config(_=Depends(auth)):
    return {"mode": "PAPER ONLY", "live_orders_enabled": False, "series": SERIES,
            "scanner_method": "Series query (" + ",".join(SERIES) + ") with paginated text-scan fallback",
            "max_pages": MAX_PAGES, "refresh_seconds": REFRESH_SECONDS, "auto": _auto_info()}


# ---------- dashboard page (embedded so the app runs from just app.py + requirements.txt) ----------
INDEX_HTML = r'''<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>KASHA V2</title><style>
:root{color-scheme:dark;--bg:#0b1020;--panel:#141c30;--line:#26334d;--muted:#9aabc5;--white:#eef4ff;--green:#5be0a0;--red:#ff7885;--blue:#8ab4ff}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--white);font:15px system-ui,-apple-system,sans-serif}
main{max-width:1050px;margin:auto;padding:20px 14px 60px}.top{display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap}
h1{margin:0;font-size:28px;letter-spacing:2px}.sub,.muted{color:var(--muted)}.pill{border:1px solid #2c7758;color:var(--green);padding:5px 10px;border-radius:99px;font-size:12px}
.grid{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:10px;margin:20px 0}
.card,.panel{background:var(--panel);border:1px solid var(--line);border-radius:14px;padding:15px}.metric{font-size:25px;font-weight:700;margin-top:7px}
.panel{margin:12px 0}.panel h2{font-size:17px;margin:0 0 12px}.row{display:flex;justify-content:space-between;gap:10px;align-items:center;flex-wrap:wrap}
button{background:#315b9c;color:white;border:0;border-radius:9px;padding:10px 14px;font-weight:650;cursor:pointer}button.secondary{background:#26334d}button:disabled{opacity:.5}
.market{border-top:1px solid var(--line);padding:13px 0}.market:first-of-type{border:0}.market strong{display:block;margin-bottom:5px}.tag{font-size:12px;color:var(--blue)}
input,select{background:#0d1527;color:var(--white);border:1px solid var(--line);border-radius:8px;padding:10px;min-width:0;width:100%}label{display:block;color:var(--muted);font-size:12px;margin-bottom:5px}.formgrid{display:grid;grid-template-columns:2fr 1fr 1fr 1fr;gap:9px}
.notice{padding:12px;border-radius:10px;background:#202b42;color:#d5e3ff;margin:10px 0}.error{background:#3b2029;color:#ffb9c0}.good{color:var(--green)}table{width:100%;border-collapse:collapse;font-size:13px}td,th{text-align:left;padding:9px 6px;border-bottom:1px solid var(--line)}th{color:var(--muted)}
a{color:var(--blue)}@media(max-width:650px){.grid{grid-template-columns:repeat(2,1fr)}.formgrid{grid-template-columns:1fr 1fr}.formgrid .wide{grid-column:1/-1}main{padding:16px 11px}}
</style></head><body><main>
<div class="top"><div><h1>KASHA</h1><div class="sub">Crypto market co-pilot · V2</div></div><span class="pill">PAPER MODE ONLY</span></div>
<div id="notice" class="notice">Connecting to KASHA…</div>
<section class="grid">
<div class="card"><div class="muted">Paper bankroll</div><div class="metric" id="bankroll">—</div></div>
<div class="card"><div class="muted">Realized P&amp;L</div><div class="metric" id="pnl">—</div></div>
<div class="card"><div class="muted">Markets found</div><div class="metric" id="count">—</div></div>
<div class="card"><div class="muted">Open paper trades</div><div class="metric" id="open">—</div></div>
</section>
<section class="panel"><div class="row"><h2>Market scanner</h2><button id="scan" onclick="scan()">Refresh markets</button></div>
<div class="muted" id="scanmeta">Waiting for scan…</div><div id="markets"></div></section>
<section class="panel"><div class="row"><h2>Auto paper trader</h2><button id="autobtn" class="secondary" onclick="toggleAuto()">…</button></div>
<div class="muted" id="autometa">Loading…</div><pre id="autolog" class="muted" style="font-size:12px;white-space:pre-wrap;margin:10px 0 0"></pre></section>
<section class="panel"><h2>Record a paper position</h2>
<div class="notice">This only records a simulation in KASHA. It never sends an order to Kalshi.</div>
<div class="formgrid">
<div class="wide"><label>Market ticker</label><input id="ticker" placeholder="Select a market above or enter ticker"></div>
<div><label>Side</label><select id="side"><option>YES</option><option>NO</option></select></div>
<div><label>Entry price ($0–$1)</label><input id="price" type="number" min=".01" max=".99" step=".01" placeholder=".50"></div>
<div><label>Contracts</label><input id="contracts" type="number" min="1" step="1" value="1"></div>
<div class="wide"><button onclick="addTrade()">Record paper trade</button></div>
</div></section>
<section class="panel"><h2>Performance</h2><div id="stats" class="muted">Loading…</div><div class="muted" style="margin-top:8px">Download data: <a href="/api/export/quotes.csv">quotes</a> · <a href="/api/export/outcomes.csv">outcomes</a> · <a href="/api/export/trades.csv">trades</a></div></section>
<section class="panel"><h2>Paper trade history</h2><div id="trades" class="muted">Loading…</div></section>
<div class="muted" style="font-size:12px;margin-top:20px">Market data is public and may be delayed. Scanner matches market descriptions and can require adjustment if Kalshi naming changes. No strategy profitability is implied.</div>
</main><script>
async function api(path,opts={}){let r=await fetch(path,{...opts,headers:{'Content-Type':'application/json',...(opts.headers||{})}});if(r.status===401){document.getElementById('notice').textContent='Login required. Refresh and enter your dashboard username and password.';throw Error('Login required')}let d=await r.json();if(!r.ok)throw Error(d.detail||'Request failed');return d}
function money(x){return '$'+Number(x||0).toFixed(2)}
function note(t,bad=false){let n=document.getElementById('notice');n.textContent=t;n.className='notice'+(bad?' error':'')}
async function load(){try{let s=await api('/api/status');renderAuto(s.auto);document.getElementById('bankroll').textContent=money(s.bankroll);document.getElementById('pnl').textContent=money(s.realized_pnl);document.getElementById('count').textContent=s.market_count;document.getElementById('open').textContent=s.open_trades;
let m=await api('/api/markets');document.getElementById('scanmeta').textContent=`Scanned ${m.raw_markets_scanned} markets across ${m.pages_scanned} page(s). Last scan: ${m.last_scan||'not yet'}`;
if(m.error){note(m.error,true)}else if(!m.markets.length){note('Scan completed successfully, but no matching BTC/ETH 15-minute markets were found in the scanned pages. This is different from an API error.')}
document.getElementById('markets').innerHTML=m.markets.map(x=>`<div class="market"><strong>${esc(x.title)}</strong><div class="tag">${esc(x.ticker)} · ${esc(x.status)}</div><div class="muted">YES bid ${x.yes_bid??'—'} · YES ask ${x.yes_ask??'—'} · Last ${x.last_price??'—'}</div><div class="row" style="margin-top:8px"><button class="secondary" onclick="selectMarket('${esc(x.ticker)}',${x.yes_ask??.5})">Use for paper trade</button>${x.market_url?`<a href="${x.market_url}" target="_blank" rel="noopener">Open on Kalshi</a>`:''}</div></div>`).join('')||'<p class="muted">No matching markets on this scan.</p>';
await loadTrades();}catch(e){note(e.message,true)}}
function esc(s){return String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))}
function selectMarket(t,p){document.getElementById('ticker').value=t;document.getElementById('price').value=Number(p).toFixed(2)}
async function scan(){let b=document.getElementById('scan');b.disabled=true;b.textContent='Scanning…';try{await api('/api/scan',{method:'POST',body:'{}'});await load()}catch(e){note(e.message,true)}finally{b.disabled=false;b.textContent='Refresh markets'}}
async function addTrade(){try{let body={ticker:document.getElementById('ticker').value,side:document.getElementById('side').value,entry_price:Number(document.getElementById('price').value),contracts:Number(document.getElementById('contracts').value)};let r=await api('/api/paper/trades',{method:'POST',body:JSON.stringify(body)});note(r.message);await load()}catch(e){note(e.message,true)}}
let autoOn=false;
function renderAuto(a){autoOn=a.enabled;let b=document.getElementById('autobtn');b.textContent=a.enabled?'Turn OFF':'Turn ON';b.className=a.enabled?'':'secondary';
document.getElementById('autometa').textContent=(a.enabled?'RUNNING':'OFF')+` · $${a.stake_usd} per trade · max ${a.max_open} open · price ${a.price_band[0]}–${a.price_band[1]} · last engine tick: ${a.last_tick||'not yet'}`+(a.engine_error?` · ERROR: ${a.engine_error}`:'');
document.getElementById('autolog').textContent=(a.log||[]).slice(0,12).join('\n')||'No activity yet.'}
async function toggleAuto(){try{renderAuto(await api('/api/auto',{method:'POST',body:JSON.stringify({enabled:!autoOn})}))}catch(e){note(e.message,true)}}
async function loadStats(){try{let d=await api('/api/stats'),a=d.all;document.getElementById('stats').textContent=a.settled?`${a.settled} settled · win rate ${(a.win_rate*100).toFixed(1)}% vs break-even ${(a.break_even_win_rate*100).toFixed(1)}% (avg entry) · P&L ${money(a.pnl)} · ${a.pnl_per_contract>=0?'+':''}${a.pnl_per_contract.toFixed(3)}/contract. Few trades = mostly noise. Fees included.`+' By exit: '+Object.entries(d.by_exit||{}).map(([k,v])=>`${k} ${v.n} (${money(v.pnl)})`).join(' · ')+' || Strategies: '+Object.entries(d.by_strategy||{}).map(([k,v])=>`${k} ${v.settled} trades, win ${(v.win_rate*100).toFixed(0)}% vs break-even ${(v.break_even_win_rate*100).toFixed(0)}%, ${money(v.pnl)}`).join(' | '):'No settled trades yet.'}catch(e){}}
async function loadTrades(){loadStats();let d=await api('/api/trades');let rows=d.trades;if(!rows.length){document.getElementById('trades').textContent='No paper trades recorded yet.';return}
document.getElementById('trades').innerHTML='<div style="overflow:auto"><table><thead><tr><th>Market</th><th>Side</th><th>Entry</th><th>Contracts</th><th>Status</th><th>By</th><th>Action</th></tr></thead><tbody>'+rows.map(x=>`<tr><td>${esc(x.ticker)}</td><td>${x.side}</td><td>${money(x.entry_price)}</td><td>${x.contracts}</td><td>${x.status}</td><td>${x.source||'manual'}</td><td>${x.status==='open'?`<button class="secondary" onclick="settle(${x.id})">Settle</button>`:money(x.pnl)}</td></tr>`).join('')+'</tbody></table></div>'}
async function settle(id){let outcome=prompt('Enter the final market outcome: YES or NO');if(!outcome)return;try{let r=await api('/api/paper/settle/'+id,{method:'POST',body:JSON.stringify({outcome})});note(r.message+' P&L: '+money(r.pnl));await load()}catch(e){note(e.message,true)}}
load();setInterval(load,60000);
</script></body></html>
'''

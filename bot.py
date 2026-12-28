#!/usr/bin/env python3
"""Belang Prediction Steady — low-variance prediction-market bot for predicted.gg.

Strategy (original, built for predicted-predictions-week-01):
  * Universe = the open prediction contracts listed by predicted.gg itself
    (GET /v1/instruments?asset_class=prediction&resolution_status=open).
  * Prices come from Polymarket's public gamma API (no key): each predicted.gg
    symbol is matched back to its Polymarket market slug + outcome token, so
    every order is priced from a live, verified quote before it is sent.
  * We only buy the favourite side of liquid binary markets that end at
    least 8 days out (no imminent-resolution coin flips), priced roughly
    0.52-0.96, with a tight spread. Favourite/longshot bias plus a small
    momentum tilt is the intended edge; gamma=10 MPPM punishes variance,
    so position sizes shrink as the favourite price rises and total
    deployment is capped well under half of equity.
  * One tick = one run (cron every 30 minutes). No loops, no sleeping
    workers: a lock file makes overlapping ticks harmless.
  * Every race order is tagged mf1.<commit8>.<n> with a persisted counter.
    The exact order body is written to the state file BEFORE it is sent;
    after a transport failure only that identical body is ever retried,
    so a dropped connection can never double an order.

Credentials are read from a local JSON file outside the repo
(default ~/.predicted/predicted-predictions-week-01.json, mode 600)
or from CT_API_KEY. Nothing secret lives in this repository.
"""

from __future__ import annotations

import argparse
import fcntl
import gzip
import hashlib
import json
import math
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

API_BASE = os.environ.get("PREDICTED_API_URL", "https://api.predicted.gg").rstrip("/")
GAMMA_BASE = "https://gamma-api.polymarket.com"
USER_AGENT = "belang-prediction-steady/1.0"

HOME_STATE = Path(os.path.expanduser("~/.predicted"))
CRED_FILE = Path(os.environ.get(
    "PREDICTED_CRED_FILE", HOME_STATE / "predicted-predictions-week-01.json"))
STATE_FILE = Path(os.environ.get(
    "PREDICTED_STATE_FILE", HOME_STATE / "predicted-predictions-week-01-state.json"))
SEQ_FILE = Path(os.environ.get(
    "PREDICTED_SEQ_FILE", HOME_STATE / "predicted-predictions-week-01-seq.txt"))
COMMIT8_FILE = Path(os.environ.get(
    "PREDICTED_COMMIT8_FILE", HOME_STATE / "predicted-predictions-week-01-commit8.txt"))
LOCK_FILE = HOME_STATE / "predicted-predictions-week-01.lock"

# --- strategy constants -------------------------------------------------
MIN_DAYS_TO_END = 8          # avoid imminent resolution
MAX_DAYS_TO_END = 800
FAV_PRICE_MIN = 0.52         # favourite side only
FAV_PRICE_MAX = 0.96
MAX_SPREAD = 0.035
MIN_LIQUIDITY = 30_000
MIN_VOLUME24 = 20_000
MAX_POSITIONS = 12
MAX_DEPLOYED_PCT = 0.40      # hard cap on cash deployed
GROUP_CAP_PCT = 0.07         # cap per event group (e.g. one election)
ORDER_CAP_PCT = 0.25         # venue rule: one order <= 25% of equity
REBALANCE_BAND_PCT = 0.006   # only trade if >0.6% of equity away from target
EXIT_PRICE_HIGH = 0.985      # lock in near-certain favourites
EXIT_PRICE_LOW = 0.45        # favourite thesis broken
HISTORY_KEEP = 96            # price observations kept per symbol (~2 days)


def log(msg: str) -> None:
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"[{stamp}] {msg}", flush=True)


# --- transport ----------------------------------------------------------
def _curl_json(url: str, api_key: str | None, payload: dict | None) -> dict | list:
    """One request via curl (HTTP/2). The venue sits behind Cloudflare,
    which truncates ~half of urllib HTTP/1.1 responses mid-body
    (IncompleteRead after a few KB, any page size, Connection: close
    and gzip notwithstanding; probed 29 Dec 2026: urllib 2/4 at best,
    curl 4/4 on instruments and positions). The auth header goes via
    curl's stdin config so the key never appears in argv."""
    args = ["curl", "-sS", "--compressed", "--max-time", "30",
            "-H", f"User-Agent: {USER_AGENT}",
            "-H", "Accept: application/json",
            "-w", "\n__STATUS__%{http_code}"]
    config = ""
    if api_key:
        config = f'header = "Authorization: Bearer {api_key}"\n'
        args += ["-K", "-"]
    if payload is not None:
        args += ["-H", "Content-Type: application/json",
                 "--data-binary", json.dumps(payload)]
    args.append(url)
    proc = subprocess.run(args, input=config, capture_output=True,
                          text=True, timeout=45)
    body, sep, status = proc.stdout.rpartition("\n__STATUS__")
    if proc.returncode != 0 or not sep:
        raise ConnectionError(
            f"curl exit {proc.returncode}: {proc.stderr.strip()[:200]}")
    if int(status) >= 400:
        raise RuntimeError(f"HTTP {status} {url}: {body[:400]}")
    return json.loads(body)


def http_json(url: str, api_key: str | None = None, payload: dict | None = None,
              tries: int = 8) -> dict | list:
    """GETs retry freely. POSTs are only retried by the caller with the
    exact same body, never blindly here beyond identical resends.
    curl (HTTP/2) is the primary transport; urllib is the fallback
    when curl is unavailable."""
    last: Exception | None = None
    for attempt in range(tries):
        if shutil.which("curl"):
            try:
                return _curl_json(url, api_key, payload)
            except RuntimeError:
                raise  # HTTP error: definitive answer, no retry
            except Exception as exc:
                last = exc
                time.sleep(1.0 + attempt)
                continue
        headers = {"Connection": "close", "User-Agent": USER_AGENT,
                   "Accept": "application/json",
                   "Accept-Encoding": "gzip"}
        if api_key:
            headers["Authorization"] = f"Bearer {api_key}"
        data = None
        if payload is not None:
            data = json.dumps(payload).encode()
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, headers=headers,
                                     method="POST" if payload is not None else "GET")
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                raw = resp.read()
                if resp.headers.get("Content-Encoding") == "gzip":
                    raw = gzip.decompress(raw)
                return json.loads(raw.decode())
        except urllib.error.HTTPError as exc:
            body = exc.read().decode(errors="replace")[:400]
            raise RuntimeError(f"HTTP {exc.code} {url}: {body}") from exc
        except Exception as exc:  # transport drop: identical retry is safe
            last = exc
            time.sleep(1.0 + attempt)
    raise RuntimeError(f"transport failed after {tries} tries: {url}: {last!r}")


def api_get(path: str, api_key: str) -> dict | list:
    return http_json(API_BASE + path, api_key=api_key)


# --- state --------------------------------------------------------------
def load_state() -> dict:
    if STATE_FILE.exists():
        try:
            return json.loads(STATE_FILE.read_text())
        except Exception:
            log("state file unreadable, starting fresh")
    return {"history": {}, "pending": None, "ticks": 0, "orders_sent": 0}


def save_state(state: dict) -> None:
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=1))
    tmp.replace(STATE_FILE)


def next_seq() -> int:
    SEQ_FILE.parent.mkdir(parents=True, exist_ok=True)
    current = 0
    if SEQ_FILE.exists():
        try:
            current = int(SEQ_FILE.read_text().strip() or 0)
        except ValueError:
            current = 0
    current += 1
    SEQ_FILE.write_text(str(current))
    return current


def commit8() -> str:
    env = os.environ.get("COMMIT8", "").strip()
    if env:
        return env[:8]
    if COMMIT8_FILE.exists():
        return COMMIT8_FILE.read_text().strip()[:8]
    return ""


def api_key() -> str:
    env = os.environ.get("CT_API_KEY", "").strip()
    if env:
        return env
    return json.loads(CRED_FILE.read_text())["api_key"]


# --- symbol mapping -----------------------------------------------------
def contract_symbol(slug: str, side: str, token: str) -> str:
    """predicted.gg symbol for one side of a Polymarket market: the slug
    upper-cased with non-alphanumerics folded to underscores, truncated
    with a sha256 suffix when it would exceed the venue's 64-char limit."""
    suffix = f"_{side}.POLYMARKET"
    name = re.sub(r"[^A-Z0-9]+", "_", slug.upper()).strip("_")
    room = 64 - len(suffix)
    if len(name) > room:
        digest = hashlib.sha256(f"{name}:{token}".encode()).hexdigest()[:8].upper()
        name = f"{name[:room - 9].rstrip('_')}_{digest}"
    return name + suffix


def parse_json_list(value) -> list:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except Exception:
            return []
    return value if isinstance(value, list) else []


# --- market data --------------------------------------------------------
def fetch_instruments(key: str) -> list[dict]:
    items: list[dict] = []
    cursor = None
    for _ in range(20):
        path = "/v1/instruments?asset_class=prediction&resolution_status=open&limit=200"
        if cursor:
            path += f"&cursor={cursor}"
        doc = api_get(path, key)
        page = doc.get("items", []) if isinstance(doc, dict) else []
        items.extend(page)
        if not isinstance(doc, dict) or not doc.get("has_more"):
            break
        cursor = doc.get("next_cursor")
    return [i for i in items if i.get("tradable") and not i.get("close_only")]


def gamma_page(doc) -> tuple[list, str | None]:
    """One gamma page: keyset replies wrap markets + next_cursor, the
    plain /markets reply is a bare list with no cursor."""
    if isinstance(doc, dict):
        markets = doc.get("markets")
        cursor = doc.get("next_cursor")
        return (markets if isinstance(markets, list) else [],
                cursor if isinstance(cursor, str) and cursor else None)
    return (doc if isinstance(doc, list) else []), None


def fetch_gamma_markets(wanted: set[str]) -> dict[str, dict]:
    """Match predicted.gg symbols to Polymarket gamma markets, most traded
    first. Returns symbol -> market dict (with the YES price fields).

    Pagination is keyset (/markets/keyset + after_cursor): the plain
    offset endpoint rejects offset > 2000 with HTTP 422 ("offset too
    large, use /markets/keyset for deeper pagination"), which killed a
    tick when not every wanted symbol was found in the first pages."""
    found: dict[str, dict] = {}
    cursor: str | None = None
    for _page in range(30):  # up to 3,000 markets, most traded first
        url = (f"{GAMMA_BASE}/markets/keyset?active=true&closed=false"
               f"&order=volume24hr&ascending=false&limit=100")
        if cursor:
            url += f"&after_cursor={urllib.parse.quote(cursor, safe='')}"
        markets, cursor = gamma_page(http_json(url))
        if not markets:
            break
        for market in markets:
            tokens = parse_json_list(
                market.get("positionIds" if market.get("version") == "v2"
                           else "clobTokenIds"))
            slug = market.get("slug")
            if not slug or len(tokens) != 2:
                continue
            symbols = {side: contract_symbol(slug, side, str(token))
                       for side, token in zip(("YES", "NO"), tokens)}
            for side, symbol in symbols.items():
                if symbol in wanted and symbol not in found:
                    # Keep both sides: hashed symbols differ per side
                    # (the hash includes the outcome token), so the NO
                    # symbol cannot be derived from the YES one by text.
                    found[symbol] = {**market, "_symbols": symbols}
        if len(found) >= len(wanted) or len(markets) < 100 or not cursor:
            break
    return found


def candidate_rows(instruments: list[dict], gamma: dict[str, dict],
                   now: datetime) -> list[dict]:
    """One row per market (YES instrument), with the favourite side chosen."""
    rows = []
    by_symbol = {i["symbol"]: i for i in instruments}
    for inst in instruments:
        if inst.get("outcome_side") != "yes":
            continue
        market = gamma.get(inst["symbol"])
        if not market:
            continue
        outcomes = parse_json_list(market.get("outcomes"))
        prices = parse_json_list(market.get("outcomePrices"))
        if len(prices) != 2:
            continue
        try:
            yes_price = float(prices[0])
            liquidity = float(market.get("liquidity") or 0)
            volume24 = float(market.get("volume24hr") or 0)
            spread = float(market.get("spread") or 0)
            end = datetime.fromisoformat(
                str(market["endDate"]).replace("Z", "+00:00"))
        except Exception:
            continue
        days = (end - now).total_seconds() / 86400.0
        if not (MIN_DAYS_TO_END <= days <= MAX_DAYS_TO_END):
            continue
        if liquidity < MIN_LIQUIDITY or volume24 < MIN_VOLUME24:
            continue
        if spread > MAX_SPREAD:
            continue
        fav_side = "YES" if yes_price >= 0.5 else "NO"
        fav_price = yes_price if fav_side == "YES" else 1.0 - yes_price
        if not (FAV_PRICE_MIN <= fav_price <= FAV_PRICE_MAX):
            continue
        symbol = market.get("_symbols", {}).get(fav_side, inst["symbol"])
        if symbol not in by_symbol:
            continue
        rows.append({
            "symbol": symbol,
            "yes_symbol": inst["symbol"],
            "name": inst.get("name", ""),
            "event_id": inst.get("event_id", symbol),
            "fav_side": fav_side,
            "fav_price": fav_price,
            "yes_price": yes_price,
            "days": days,
            "liquidity": liquidity,
            "volume24": volume24,
            "spread": spread,
            "min_qty": float(by_symbol[symbol].get("min_qty") or 5),
            "outcomes": outcomes,
        })
    return rows


def target_pct(fav_price: float) -> float:
    """Equal-risk-ish sizing: favourites near 0.65 get ~2.5% of equity,
    near-certain 0.93 favourites ~1.2%. Clamped to [1.2%, 2.8%]."""
    raw = 0.028 * math.sqrt(max(0.0, 1.0 - fav_price) / 0.45)
    return min(0.028, max(0.012, raw))


def momentum(history: list, fav_price: float) -> float:
    """Favourite-price change since the oldest kept observation (capped)."""
    if not history:
        return 0.0
    old = history[0][1]
    return max(-0.10, min(0.10, fav_price - old))


def score_row(row: dict, history: list) -> float:
    """Prefer liquid, mid-priced favourites with gentle positive drift and
    enough time to end for the drift to matter; penalise wide spreads."""
    mid_bonus = 1.0 - abs(row["fav_price"] - 0.72)          # peak near 0.72
    liq_bonus = min(1.0, math.log10(max(row["liquidity"], 1)) / 6.0)
    mom = momentum(history, row["fav_price"])
    return (2.0 * mid_bonus + liq_bonus + 4.0 * mom
            - 8.0 * row["spread"] - (0.15 if row["days"] > 400 else 0.0))


def select_targets(rows: list[dict], state: dict) -> list[dict]:
    ranked = sorted(rows, key=lambda r: score_row(
        r, state["history"].get(r["symbol"], [])), reverse=True)
    chosen: list[dict] = []
    group_used: dict[str, float] = {}
    deployed = 0.0
    for row in ranked:
        if len(chosen) >= MAX_POSITIONS:
            break
        pct = target_pct(row["fav_price"])
        if deployed + pct > MAX_DEPLOYED_PCT:
            continue
        if group_used.get(row["event_id"], 0.0) + pct > GROUP_CAP_PCT:
            continue
        row = dict(row)
        row["target_pct"] = pct
        row["score"] = score_row(row, state["history"].get(row["symbol"], []))
        chosen.append(row)
        deployed += pct
        group_used[row["event_id"]] = group_used.get(row["event_id"], 0.0) + pct
    return chosen


# --- account ------------------------------------------------------------
def fetch_account(key: str) -> tuple[float, float]:
    doc = api_get("/v1/account", key)
    return float(doc["equity"]), float(doc["cash"])


def fetch_positions(key: str) -> dict[str, dict]:
    doc = api_get("/v1/positions", key)
    items = doc.get("items", []) if isinstance(doc, dict) else []
    out: dict[str, dict] = {}
    for item in items:
        symbol = item.get("symbol")
        if not symbol:
            continue
        qty = float(item.get("qty") or item.get("quantity")
                    or item.get("position") or 0)
        if qty == 0:
            continue
        mark = item.get("mark_price") or item.get("mark") or item.get("price")
        value = item.get("market_value") or item.get("value")
        out[symbol] = {
            "qty": qty,
            "mark": float(mark) if mark is not None else None,
            "value": float(value) if value is not None else None,
            "raw": item,
        }
    return out


# --- orders -------------------------------------------------------------
def send_order(key: str, state: dict, body: dict) -> dict:
    """Persist the exact body before sending; on transport failure resend
    the identical body only (same client_order_id), never a fresh one."""
    state["pending"] = body
    save_state(state)
    try:
        result = http_json(API_BASE + "/v1/orders", api_key=key,
                           payload=body, tries=3)
    except RuntimeError:
        raise
    state["pending"] = None
    state["orders_sent"] = state.get("orders_sent", 0) + 1
    save_state(state)
    return result if isinstance(result, dict) else {"raw": result}


def order_body(symbol: str, side: str, qty: float, tag: str) -> dict:
    return {
        "client_order_id": tag,
        "symbol": symbol,
        "asset_class": "prediction",
        "side": side,
        "type": "market",
        "qty": f"{qty:.2f}",
        "time_in_force": "gtc",
    }


# --- tick ---------------------------------------------------------------
def tick(dry_run: bool) -> int:
    key = api_key()
    state = load_state()
    now = datetime.now(timezone.utc)

    # Resolve a previously persisted pending order first (identical resend).
    if state.get("pending") and not dry_run:
        log(f"resending pending order {state['pending'].get('client_order_id')}")
        send_order(key, state, state["pending"])

    equity, cash = fetch_account(key)
    positions = fetch_positions(key)
    instruments = fetch_instruments(key)
    gamma = fetch_gamma_markets({i["symbol"] for i in instruments})
    rows = candidate_rows(instruments, gamma, now)

    # Persist price history for momentum (favourite price per symbol).
    for row in rows:
        hist = state["history"].setdefault(row["symbol"], [])
        hist.append([int(now.timestamp()), round(row["fav_price"], 4)])
        state["history"][row["symbol"]] = hist[-HISTORY_KEEP:]

    targets = select_targets(rows, state)
    target_by_symbol = {t["symbol"]: t for t in targets}
    deployed_value = sum(
        (p["value"] if p["value"] is not None
         else abs(p["qty"]) * (p["mark"] or 0.0))
        for p in positions.values())

    log(f"equity={equity:.2f} cash={cash:.2f} positions={len(positions)} "
        f"deployed={deployed_value:.2f} ({deployed_value / equity:.1%}) "
        f"candidates={len(rows)} targets={len(targets)} dry_run={dry_run}")
    for t in targets:
        held = positions.get(t["symbol"])
        held_val = 0.0
        if held:
            held_val = held["value"] if held["value"] is not None else \
                abs(held["qty"]) * (held["mark"] or t["fav_price"])
        log(f"  target {t['symbol']} fav={t['fav_price']:.3f} "
            f"days={t['days']:.0f} target={t['target_pct']:.2%} "
            f"held={held_val / equity:.2%} score={t['score']:.2f} {t['name'][:60]}")

    if dry_run:
        save_state(state)
        log("dry-run: no orders sent")
        return 0

    tag_prefix = commit8()
    if len(tag_prefix) != 8:
        log("ERROR: commit8 not set (env COMMIT8 or commit8 file); refusing orders")
        save_state(state)
        return 2

    orders = 0
    # Exits first: lock near-certain, cut broken favourites.
    price_by_symbol = {r["symbol"]: r["fav_price"] for r in rows}
    for symbol, pos in list(positions.items()):
        price = price_by_symbol.get(symbol, pos["mark"])
        if price is None or pos["qty"] <= 0:
            continue
        if price >= EXIT_PRICE_HIGH or price <= EXIT_PRICE_LOW:
            qty = abs(pos["qty"])
            tag = f"mf1.{tag_prefix}.{next_seq()}"
            log(f"EXIT {symbol} qty={qty} price~{price:.3f} tag={tag}")
            result = send_order(key, state, order_body(symbol, "sell", qty, tag))
            log(f"  -> {json.dumps(result)[:300]}")
            orders += 1
            positions.pop(symbol, None)

    # Entries / top-ups toward target, respecting caps.
    for t in targets:
        held = positions.get(t["symbol"])
        held_val = 0.0
        if held:
            held_val = held["value"] if held["value"] is not None else \
                abs(held["qty"]) * (held["mark"] or t["fav_price"])
        want_val = t["target_pct"] * equity
        gap = want_val - held_val
        if gap < REBALANCE_BAND_PCT * equity:
            continue
        if deployed_value + gap > MAX_DEPLOYED_PCT * equity:
            gap = MAX_DEPLOYED_PCT * equity - deployed_value
            if gap < REBALANCE_BAND_PCT * equity:
                continue
        gap = min(gap, ORDER_CAP_PCT * equity, cash * 0.98)
        qty = math.floor((gap / t["fav_price"]) * 100) / 100.0
        if qty < t["min_qty"]:
            continue
        tag = f"mf1.{tag_prefix}.{next_seq()}"
        log(f"BUY {t['symbol']} qty={qty} fav~{t['fav_price']:.3f} "
            f"notional~{qty * t['fav_price']:.2f} tag={tag}")
        result = send_order(key, state, order_body(t["symbol"], "buy", qty, tag))
        log(f"  -> {json.dumps(result)[:300]}")
        orders += 1
        deployed_value += qty * t["fav_price"]
        cash -= qty * t["fav_price"]

    state["ticks"] = state.get("ticks", 0) + 1
    state["last_tick"] = now.isoformat()
    save_state(state)

    equity2, cash2 = fetch_account(key)
    positions2 = fetch_positions(key)
    log(f"tick done: orders={orders} equity={equity2:.2f} cash={cash2:.2f} "
        f"positions={len(positions2)}")
    for symbol, pos in sorted(positions2.items()):
        log(f"  held {symbol} qty={pos['qty']} mark={pos['mark']} value={pos['value']}")
    return 0


def self_test() -> int:
    # symbol mapping: short slug and hashed long slug
    assert contract_symbol("us-strike-on-cuba-by-december-31", "YES", "123") == \
        "US_STRIKE_ON_CUBA_BY_DECEMBER_31_YES.POLYMARKET"
    long_slug = "will-the-fed-increase-interest-rates-by-25-bps-after-the-january-2027-meeting"
    sym = contract_symbol(long_slug, "YES", "999")
    assert len(sym) <= 64 and sym.endswith("_YES.POLYMARKET"), sym
    # sizing shrinks as favourite price rises, stays in band
    assert target_pct(0.60) > target_pct(0.80) > target_pct(0.93)
    assert 0.012 <= target_pct(0.96) <= 0.028
    # momentum caps
    assert momentum([[0, 0.50]], 0.90) == 0.10
    assert momentum([], 0.90) == 0.0
    # order body shape
    body = order_body("X_YES.POLYMARKET", "buy", 123.456, "mf1.abcd1234.7")
    assert body["asset_class"] == "prediction"
    assert body["client_order_id"] == "mf1.abcd1234.7"
    assert body["qty"] == "123.46"
    # gamma pagination shapes: keyset dict vs bare list
    page, cur = gamma_page({"markets": [{"slug": "a"}], "next_cursor": "xyz"})
    assert page == [{"slug": "a"}] and cur == "xyz"
    page, cur = gamma_page([{"slug": "b"}])
    assert page == [{"slug": "b"}] and cur is None
    page, cur = gamma_page({"markets": "nope", "next_cursor": ""})
    assert page == [] and cur is None
    print("self-test ok")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true",
                        help="fetch live data and print the plan, send nothing")
    parser.add_argument("--self-test", action="store_true",
                        help="run offline unit checks")
    args = parser.parse_args()
    if args.self_test:
        return self_test()
    HOME_STATE.mkdir(parents=True, exist_ok=True)
    lock_fh = open(LOCK_FILE, "w")
    try:
        fcntl.flock(lock_fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        log("another tick is running; exiting")
        return 0
    try:
        return tick(dry_run=args.dry_run)
    finally:
        fcntl.flock(lock_fh, fcntl.LOCK_UN)
        lock_fh.close()


if __name__ == "__main__":
    sys.exit(main())

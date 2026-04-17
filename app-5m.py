"""
poly-v1 — Fast manual Polymarket trading UI (BTC 5-minute markets).

Single-file FastAPI server with:
  - Auto-discovery of BTC 5m rotating markets via Gamma API
  - WebSocket to Polymarket CLOB for real-time bid/ask
  - REST endpoints for Buy UP, Buy DOWN, Sell ALL
  - Server-Sent Events (SSE) to push live prices to browser
  - Simple HTML dashboard served at /
"""

import math
import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Optional

import aiohttp
import websockets
from dotenv import load_dotenv
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse
from starlette.responses import StreamingResponse

from poly_trader import PolyTrader, PolyOrderResult

load_dotenv()

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s %(message)s",
    handlers=[
        logging.FileHandler("trade-5m.log"),
        logging.StreamHandler(),
    ],
)
log = logging.getLogger("poly.app5m")
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
POLY_WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
GAMMA_API = "https://gamma-api.polymarket.com"
CLOB_API = "https://clob.polymarket.com"
POLY_EVENT_SLUG_PREFIX = "btc-updown-5m"

TRADE_SIZE = float(os.getenv("TRADE_SIZE", "10"))  # shares per click
PORT = int(os.getenv("PORT", "8898"))
MARKET_ORDER = os.getenv("MARKET_ORDER", "true").strip().lower() == "true"  # false = limit @ 99¢/1¢

# Auto-sell triggers (in cents, i.e. 10 = $0.10)
STOP_LOSS_CENTS = float(os.getenv("STOP_LOSS_CENTS", "30"))  # sell if price drops this much below bought
TAKE_PROFIT_CENTS = float(os.getenv("TAKE_PROFIT_CENTS", "15"))  # sell if price rises this much above bought
TAKE_PROFIT_CEIL = float(os.getenv("TAKE_PROFIT_CEIL", "95"))  # always sell if price hits this
MANUAL = os.getenv("MANUAL", "false").strip().lower() == "true"  # if true, skip take-profit auto-sell

# ---------------------------------------------------------------------------
# State
# ---------------------------------------------------------------------------

@dataclass
class MarketState:
    condition_id: str = ""
    yes_token: str = ""
    no_token: str = ""
    tick_size: str = "0.01"
    neg_risk: bool = False
    question: str = ""

    window_start: Optional[datetime] = None
    window_end: Optional[datetime] = None

    yes_bid: Optional[float] = None
    yes_ask: Optional[float] = None
    no_bid: Optional[float] = None
    no_ask: Optional[float] = None

    last_update: float = 0.0
    ws_connected: bool = False

    # position tracking (bought price in 0-1 float, e.g. 0.50 = 50c)
    yes_bought_price: Optional[float] = None
    no_bought_price: Optional[float] = None

    # trade log
    trades: list = field(default_factory=list)
    balance: Optional[float] = None
    yes_balance: Optional[float] = None
    no_balance: Optional[float] = None


state = MarketState()
trader: Optional[PolyTrader] = None
_ws_task: Optional[asyncio.Task] = None
_balance_task: Optional[asyncio.Task] = None

# SSE subscribers
_sse_queues: list[asyncio.Queue] = []


def broadcast_state():
    """Push current state to all SSE subscribers."""
    remaining = ""
    if state.window_end:
        secs = max((state.window_end - datetime.now(timezone.utc)).total_seconds(), 0)
        remaining = f"{int(secs//60)}:{int(secs%60):02d}"
    payload = json.dumps({
        "yes_bid": state.yes_bid,
        "yes_ask": state.yes_ask,
        "no_bid": state.no_bid,
        "no_ask": state.no_ask,
        "ws_connected": state.ws_connected,
        "balance": state.balance,
        "yes_balance": state.yes_balance,
        "no_balance": state.no_balance,
        "question": state.question,
        "last_update": state.last_update,
        "trades": state.trades[-20:],
        "window_remaining": remaining,
        "window_end_ts": state.window_end.timestamp() if state.window_end else None,
        "yes_bought_price": state.yes_bought_price,
        "yes_bought_price": state.yes_bought_price,
        "no_bought_price": state.no_bought_price,
        "stop_loss_cents": STOP_LOSS_CENTS,
        "take_profit_cents": TAKE_PROFIT_CENTS,
        "take_profit_ceil": TAKE_PROFIT_CEIL,
        "manual": MANUAL,
    })
    dead = []
    for q in _sse_queues:
        try:
            q.put_nowait(payload)
        except asyncio.QueueFull:
            dead.append(q)
    for q in dead:
        _sse_queues.remove(q)


# ---------------------------------------------------------------------------
# BTC 15m Market discovery via Gamma API
# ---------------------------------------------------------------------------

_ws_reconnect_event = asyncio.Event()


async def discover_market() -> bool:
    """Auto-discover the current BTC 15-minute window market from Gamma API."""
    global state

    now_utc = datetime.now(timezone.utc)
    base_min = (now_utc.minute // 5) * 5
    window_start = now_utc.replace(minute=base_min, second=0, microsecond=0)
    start_ts = int(window_start.timestamp())

    all_markets: list[dict] = []
    seen_ids: set[str] = set()

    async with aiohttp.ClientSession() as session:
        for offset in [0, -300, 300]:
            ts = start_ts + offset
            slug = f"{POLY_EVENT_SLUG_PREFIX}-{ts}"
            url = f"{GAMMA_API}/events"
            try:
                async with session.get(url, params={"slug": slug}) as resp:
                    if resp.status != 200:
                        continue
                    events = await resp.json()
                    for evt in events:
                        for mkt in evt.get("markets", []):
                            mid = mkt.get("id", "")
                            if mid and mid not in seen_ids and mkt.get("active") and not mkt.get("closed"):
                                seen_ids.add(mid)
                                if "eventStartTime" not in mkt and evt.get("startTime"):
                                    mkt["eventStartTime"] = evt["startTime"]
                                all_markets.append(mkt)
            except Exception as e:
                log.debug("Slug lookup %s failed: %s", slug, e)

    # Pick market whose window is current
    picked = None
    for mkt in all_markets:
        est = mkt.get("eventStartTime", "")
        if not est:
            continue
        try:
            st = datetime.fromisoformat(est.replace("Z", "+00:00"))
            if st <= now_utc < st + timedelta(minutes=5):
                picked = mkt
                state.window_start = st
                state.window_end = st + timedelta(minutes=5)
                break
        except Exception:
            continue

    if not picked and all_markets:
        picked = all_markets[0]

    if not picked:
        log.warning("No active BTC 5m market found")
        state.question = "Waiting for next window..."
        state.condition_id = ""
        state.yes_token = ""
        state.no_token = ""
        state.yes_bid = None
        state.yes_ask = None
        state.no_bid = None
        state.no_ask = None
        state.yes_bought_price = None
        state.no_bought_price = None
        broadcast_state()
        return False

    condition_id = picked.get("conditionId", "")
    tokens_raw = picked.get("clobTokenIds", "[]")
    if isinstance(tokens_raw, str):
        tokens_raw = json.loads(tokens_raw)
    yes_token = tokens_raw[0] if len(tokens_raw) > 0 else ""
    no_token = tokens_raw[1] if len(tokens_raw) > 1 else ""

    old_yes = state.yes_token
    state.condition_id = condition_id
    state.yes_token = yes_token
    state.no_token = no_token
    state.question = picked.get("question", "BTC 5m")

    # Reset prices for new window
    if yes_token != old_yes:
        state.yes_bid = None
        state.yes_ask = None
        state.no_bid = None
        state.no_ask = None
        state.yes_bought_price = None
        state.no_bought_price = None
        state.yes_balance = None
        state.no_balance = None

    # Fetch tick_size and neg_risk
    if trader and condition_id:
        loop = asyncio.get_running_loop()
        try:
            ts, nr = await loop.run_in_executor(None, trader.get_market_config, condition_id)
            state.tick_size = ts
            state.neg_risk = nr
        except Exception:
            state.tick_size = "0.01"
            state.neg_risk = False

    log.info("BTC5m: %s | ends=%s | cond=%s", state.question[:60],
             state.window_end.strftime("%H:%M:%S") if state.window_end else "?", condition_id[:16])
    broadcast_state()

    # Refresh balances for new tokens immediately
    if trader:
        asyncio.create_task(_refresh_balances())

    # Signal WS to reconnect with new tokens
    if yes_token != old_yes:
        _ws_reconnect_event.set()

    return True


async def window_rotation_loop():
    """Re-discover market at each 5-minute window boundary."""
    while True:
        try:
            now = datetime.now(timezone.utc)
            base_min = (now.minute // 5) * 5
            next_window = now.replace(minute=base_min, second=0, microsecond=0) + timedelta(minutes=5)
            wait_secs = (next_window - now).total_seconds() + 3  # 3s grace
            log.info("Next window in %.0fs", wait_secs)
            await asyncio.sleep(wait_secs)
            await discover_market()
        except asyncio.CancelledError:
            break
        except Exception as e:
            log.error("Window rotation error: %s", e)
            await asyncio.sleep(5)


# ---------------------------------------------------------------------------
# WebSocket price stream
# ---------------------------------------------------------------------------

async def ws_price_loop():
    """Connect to Poly CLOB WebSocket and stream bid/ask updates.
    Reconnects automatically when tokens change (new 15m window)."""
    while True:
        tokens = [t for t in [state.yes_token, state.no_token] if t]
        if not tokens:
            log.info("WS: no tokens yet, waiting...")
            await asyncio.sleep(3)
            continue

        _ws_reconnect_event.clear()

        try:
            async with websockets.connect(POLY_WS_URL, ping_interval=10) as ws:
                state.ws_connected = True
                log.info("WS connected, subscribing to %d tokens", len(tokens))
                broadcast_state()

                sub = json.dumps({
                    "assets_ids": tokens,
                    "type": "market",
                    "custom_feature_enabled": True,
                })
                await ws.send(sub)

                async def keepalive():
                    while True:
                        await asyncio.sleep(2)
                        try:
                            await ws.send("PING")
                        except Exception:
                            break

                async def wait_reconnect():
                    await _ws_reconnect_event.wait()

                ka_task = asyncio.create_task(keepalive())
                reconnect_task = asyncio.create_task(wait_reconnect())

                try:
                    async for raw in ws:
                        if _ws_reconnect_event.is_set():
                            log.info("WS: new window, reconnecting with new tokens")
                            break
                        if raw == "PONG":
                            continue
                        try:
                            msgs = json.loads(raw)
                            if isinstance(msgs, dict):
                                msgs = [msgs]
                            for msg in msgs:
                                _handle_ws_msg(msg)
                        except json.JSONDecodeError:
                            pass
                finally:
                    ka_task.cancel()
                    reconnect_task.cancel()

        except Exception as e:
            log.warning("WS disconnected: %s — reconnecting in 2s", e)
            state.ws_connected = False
            broadcast_state()
            await asyncio.sleep(2)


def _handle_ws_msg(msg: dict):
    """Parse a WS event and update state."""
    evt = msg.get("event_type", "")

    if evt == "best_bid_ask":
        _update_quote(
            msg.get("asset_id", ""),
            msg.get("best_bid"),
            msg.get("best_ask"),
        )
    elif evt == "book":
        asset_id = msg.get("asset_id", "")
        bids = msg.get("bids", [])
        asks = msg.get("asks", [])
        best_bid = max((float(b["price"]) for b in bids), default=None) if bids else None
        best_ask = min((float(a["price"]) for a in asks), default=None) if asks else None
        _update_quote(asset_id, best_bid, best_ask)
    elif evt == "price_change":
        for pc in msg.get("price_changes", []):
            _update_quote(
                pc.get("asset_id", ""),
                pc.get("best_bid"),
                pc.get("best_ask"),
            )


def _update_quote(asset_id: str, bid, ask):
    if not asset_id:
        return
    bid_f = float(bid) if bid is not None else None
    ask_f = float(ask) if ask is not None else None

    if asset_id == state.yes_token:
        if bid_f is not None:
            state.yes_bid = bid_f
        if ask_f is not None:
            state.yes_ask = ask_f
    elif asset_id == state.no_token:
        if bid_f is not None:
            state.no_bid = bid_f
        if ask_f is not None:
            state.no_ask = ask_f
    else:
        return

    state.last_update = time.time()
    broadcast_state()
    _check_auto_sell_triggers()


# ---------------------------------------------------------------------------
# Auto-sell triggers
# ---------------------------------------------------------------------------

_auto_sell_lock = asyncio.Lock()


def _check_auto_sell_triggers():
    """Check if any position should be auto-sold. Called on every price update."""
    # YES position check
    if (state.yes_bought_price is not None
            and state.yes_balance and state.yes_balance > 0.01
            and state.yes_bid is not None):
        bought = state.yes_bought_price
        bid = state.yes_bid
        stop_loss = bought - STOP_LOSS_CENTS / 100
        take_profit = min(TAKE_PROFIT_CEIL / 100, bought + TAKE_PROFIT_CENTS / 100)
        hit_sl = bid <= stop_loss
        hit_tp = bid >= take_profit
        if hit_sl or (hit_tp and not MANUAL):
            reason = "STOP-LOSS" if hit_sl else "TAKE-PROFIT"
            log.info("AUTO-SELL YES triggered (%s): bid=%.2f bought=%.2f SL=%.2f TP=%.2f",
                     reason, bid, bought, stop_loss, take_profit)
            state.yes_bought_price = None  # clear immediately to prevent re-trigger
            asyncio.get_event_loop().create_task(
                _execute_auto_sell("yes", reason)
            )

    # NO position check
    if (state.no_bought_price is not None
            and state.no_balance and state.no_balance > 0.01
            and state.no_bid is not None):
        bought = state.no_bought_price
        bid = state.no_bid
        stop_loss = bought - STOP_LOSS_CENTS / 100
        take_profit = min(TAKE_PROFIT_CEIL / 100, bought + TAKE_PROFIT_CENTS / 100)
        hit_sl = bid <= stop_loss
        hit_tp = bid >= take_profit
        if hit_sl or (hit_tp and not MANUAL):
            reason = "STOP-LOSS" if hit_sl else "TAKE-PROFIT"
            log.info("AUTO-SELL NO triggered (%s): bid=%.2f bought=%.2f SL=%.2f TP=%.2f",
                     reason, bid, bought, stop_loss, take_profit)
            state.no_bought_price = None  # clear immediately to prevent re-trigger
            asyncio.get_event_loop().create_task(
                _execute_auto_sell("no", reason)
            )


async def _execute_auto_sell(side: str, reason: str):
    """Execute an auto-sell for a triggered position, retrying up to 10 times on failure."""
    if _auto_sell_lock.locked():
        return  # another sell already in progress
    async with _auto_sell_lock:
        if not trader:
            return
        loop = asyncio.get_running_loop()

        if side == "yes":
            if not (state.yes_balance and state.yes_balance > 0.01):
                return
            label = f"AUTO-SELL YES ({reason})"
            token = state.yes_token
            for attempt in range(1, 11):
                sell_size = state.yes_balance
                sell_price = state.yes_bid
                result = await loop.run_in_executor(
                    None, lambda: trader.sell_market(
                        token, sell_size,
                        tick_size=state.tick_size, neg_risk=state.neg_risk,
                    )
                )
                log.info("%s attempt %d/10: price=$%.4f size=%.2f -> %s",
                         label, attempt, sell_price or 0, sell_size, result)
                _record_trade(f"{label} #{attempt}", sell_price or 0, sell_size, result)
                if result.success:
                    state.yes_bought_price = None
                    break
                err = (result.error or "").lower()
                if "500" in err or "cannot" in err or "execute" in err:
                    log.warning("%s: retryable error on attempt %d: %s", label, attempt, result.error)
                    continue
                break  # non-retryable error
            asyncio.create_task(_refresh_balances())

        elif side == "no":
            if not (state.no_balance and state.no_balance > 0.01):
                return
            label = f"AUTO-SELL NO ({reason})"
            token = state.no_token
            for attempt in range(1, 11):
                sell_size = state.no_balance
                sell_price = state.no_bid
                result = await loop.run_in_executor(
                    None, lambda: trader.sell_market(
                        token, sell_size,
                        tick_size=state.tick_size, neg_risk=state.neg_risk,
                    )
                )
                log.info("%s attempt %d/10: price=$%.4f size=%.2f -> %s",
                         label, attempt, sell_price or 0, sell_size, result)
                _record_trade(f"{label} #{attempt}", sell_price or 0, sell_size, result)
                if result.success:
                    state.no_bought_price = None
                    break
                err = (result.error or "").lower()
                if "500" in err or "cannot" in err or "execute" in err:
                    log.warning("%s: retryable error on attempt %d: %s", label, attempt, result.error)
                    continue
                break  # non-retryable error
            asyncio.create_task(_refresh_balances())


# ---------------------------------------------------------------------------
# Balance polling
# ---------------------------------------------------------------------------

async def balance_loop():
    """Poll balances every 10 seconds."""
    loop = asyncio.get_running_loop()
    while True:
        try:
            if trader:
                await _refresh_balances()
        except Exception as e:
            log.warning("Balance poll error: %s", e)
        await asyncio.sleep(10)


async def _refresh_balances():
    """Fetch latest balances and broadcast immediately."""
    if not trader:
        return
    loop = asyncio.get_running_loop()
    try:
        state.balance = await loop.run_in_executor(None, trader.get_balance)
        if state.yes_token:
            state.yes_balance = await loop.run_in_executor(
                None, trader.get_conditional_balance, state.yes_token
            )
        if state.no_token:
            state.no_balance = await loop.run_in_executor(
                None, trader.get_conditional_balance, state.no_token
            )
        broadcast_state()
    except Exception as e:
        log.warning("Balance refresh error: %s", e)


async def heartbeat_loop():
    """Broadcast state every 2s so the browser timer and prices stay fresh."""
    while True:
        await asyncio.sleep(2)
        broadcast_state()


# ---------------------------------------------------------------------------
# App lifecycle
# ---------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):
    global trader, _ws_task, _balance_task
    trader = PolyTrader()
    await discover_market()
    _ws_task = asyncio.create_task(ws_price_loop())
    _balance_task = asyncio.create_task(balance_loop())
    _rotation_task = asyncio.create_task(window_rotation_loop())
    _heartbeat_task = asyncio.create_task(heartbeat_loop())
    order_mode = "MARKET" if MARKET_ORDER else "LIMIT @ 99¢/1¢"
    log.info("Started WS + balance + rotation + heartbeat loops | Order mode: %s", order_mode)
    yield
    for t in [_ws_task, _balance_task, _rotation_task, _heartbeat_task]:
        if t:
            t.cancel()


app = FastAPI(title="Poly-v1 Manual Trader", lifespan=lifespan)


# ---------------------------------------------------------------------------
# SSE endpoint — browser subscribes for live price updates
# ---------------------------------------------------------------------------

@app.get("/events")
async def sse_events(request: Request):
    q: asyncio.Queue = asyncio.Queue(maxsize=200)
    _sse_queues.append(q)

    async def stream():
        try:
            # Yield current state immediately as first event
            remaining = ""
            if state.window_end:
                secs = max((state.window_end - datetime.now(timezone.utc)).total_seconds(), 0)
                remaining = f"{int(secs//60)}:{int(secs%60):02d}"
            initial = json.dumps({
                "yes_bid": state.yes_bid, "yes_ask": state.yes_ask,
                "no_bid": state.no_bid, "no_ask": state.no_ask,
                "ws_connected": state.ws_connected, "balance": state.balance,
                "yes_balance": state.yes_balance, "no_balance": state.no_balance,
                "question": state.question, "last_update": state.last_update,
                "trades": state.trades[-20:], "window_remaining": remaining,
                "window_end_ts": state.window_end.timestamp() if state.window_end else None,
                "yes_bought_price": state.yes_bought_price,
                "no_bought_price": state.no_bought_price,
                "stop_loss_cents": STOP_LOSS_CENTS,
                "take_profit_cents": TAKE_PROFIT_CENTS,
                "take_profit_ceil": TAKE_PROFIT_CEIL,
                "manual": MANUAL,
            })
            yield f"data: {initial}\n\n"
            while True:
                try:
                    data = await asyncio.wait_for(q.get(), timeout=20)
                    yield f"data: {data}\n\n"
                except asyncio.TimeoutError:
                    yield ": ping\n\n"
        except asyncio.CancelledError:
            pass
        finally:
            if q in _sse_queues:
                _sse_queues.remove(q)

    return StreamingResponse(
        stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


# ---------------------------------------------------------------------------
# Trade endpoints
# ---------------------------------------------------------------------------

def _record_trade(side: str, price: float, size: float, result: PolyOrderResult):
    entry = {
        "time": datetime.now(timezone.utc).strftime("%H:%M:%S"),
        "side": side,
        "price": price,
        "size": size,
        "order_id": result.order_id or "",
        "status": result.status,
        "success": result.success,
        "error": result.error,
    }
    state.trades.append(entry)
    if len(state.trades) > 100:
        state.trades = state.trades[-100:]
    broadcast_state()


@app.post("/buy_up")
async def buy_up(request: Request):
    """Buy YES token (market or limit @ $0.99)."""
    body = await request.json() if request.headers.get("content-type") == "application/json" else {}
    size = float(body.get("size", TRADE_SIZE))
    price = state.yes_ask  # for display/logging only
    if not trader:
        return JSONResponse({"error": "Trader not initialized"}, status_code=500)

    loop = asyncio.get_running_loop()
    if MARKET_ORDER:
        result = await loop.run_in_executor(
            None, lambda: trader.buy_market(
                state.yes_token, size,
                tick_size=state.tick_size, neg_risk=state.neg_risk,
            )
        )
        log.info("BUY UP (market): ref_ask=$%.4f size=%.2f -> %s", price or 0, size, result)
    else:
        # Limit order at $0.99 — guaranteed fill at current ask
        result = await loop.run_in_executor(
            None, lambda: trader.buy_limit(
                state.yes_token, 0.99, size,
                tick_size=state.tick_size, neg_risk=state.neg_risk,
            )
        )
        log.info("BUY UP (limit@$0.99): ref_ask=$%.4f size=%.2f -> %s", price or 0, size, result)
    _record_trade("BUY UP", price or 0, size, result)
    if result.success:
        state.yes_bought_price = price
        asyncio.create_task(_refresh_balances())
    return JSONResponse({
        "success": result.success,
        "order_id": result.order_id,
        "price": price,
        "size": size,
        "error": result.error,
    })


@app.post("/buy_down")
async def buy_down(request: Request):
    """Buy NO token (market or limit @ $0.99)."""
    body = await request.json() if request.headers.get("content-type") == "application/json" else {}
    size = float(body.get("size", TRADE_SIZE))
    price = state.no_ask  # for display/logging only
    if not trader:
        return JSONResponse({"error": "Trader not initialized"}, status_code=500)

    loop = asyncio.get_running_loop()
    if MARKET_ORDER:
        result = await loop.run_in_executor(
            None, lambda: trader.buy_market(
                state.no_token, size,
                tick_size=state.tick_size, neg_risk=state.neg_risk,
            )
        )
        log.info("BUY DOWN (market): ref_ask=$%.4f size=%.2f -> %s", price or 0, size, result)
    else:
        # Limit order at $0.99 — guaranteed fill at current ask
        result = await loop.run_in_executor(
            None, lambda: trader.buy_limit(
                state.no_token, 0.99, size,
                tick_size=state.tick_size, neg_risk=state.neg_risk,
            )
        )
        log.info("BUY DOWN (limit@$0.99): ref_ask=$%.4f size=%.2f -> %s", price or 0, size, result)
    _record_trade("BUY DOWN", price or 0, size, result)
    if result.success:
        state.no_bought_price = price
        asyncio.create_task(_refresh_balances())
    return JSONResponse({
        "success": result.success,
        "order_id": result.order_id,
        "price": price,
        "size": size,
        "error": result.error,
    })


@app.post("/sell_all")
async def sell_all():
    """Sell all held YES and NO tokens (market or limit @ $0.01)."""
    if not trader:
        return JSONResponse({"error": "Trader not initialized"}, status_code=500)

    loop = asyncio.get_running_loop()
    results = []

    # Refresh balances first
    await _refresh_balances()

    # Sell YES tokens
    if state.yes_balance and state.yes_balance > 0.01:
        sell_size = state.yes_balance
        sell_price = state.yes_bid
        if MARKET_ORDER:
            result = await loop.run_in_executor(
                None, lambda: trader.sell_market(
                    state.yes_token, sell_size,
                    tick_size=state.tick_size, neg_risk=state.neg_risk,
                )
            )
            log.info("SELL YES (market): ref_bid=$%.4f size=%.2f -> %s", sell_price or 0, sell_size, result)
        else:
            # Limit order at $0.01 — guaranteed fill at current bid
            result = await loop.run_in_executor(
                None, lambda: trader.sell_limit(
                    state.yes_token, 0.01, sell_size,
                    tick_size=state.tick_size, neg_risk=state.neg_risk,
                )
            )
            log.info("SELL YES (limit@$0.01): ref_bid=$%.4f size=%.2f -> %s", sell_price or 0, sell_size, result)
        _record_trade("SELL YES", sell_price or 0, sell_size, result)
        results.append({"side": "YES", "success": result.success, "size": sell_size, "price": sell_price, "error": result.error})
        if result.success:
            state.yes_bought_price = None

    # Sell NO tokens
    if state.no_balance and state.no_balance > 0.01:
        sell_size = state.no_balance
        sell_price = state.no_bid
        if MARKET_ORDER:
            result = await loop.run_in_executor(
                None, lambda: trader.sell_market(
                    state.no_token, sell_size,
                    tick_size=state.tick_size, neg_risk=state.neg_risk,
                )
            )
            log.info("SELL NO (market): ref_bid=$%.4f size=%.2f -> %s", sell_price or 0, sell_size, result)
        else:
            # Limit order at $0.01 — guaranteed fill at current bid
            result = await loop.run_in_executor(
                None, lambda: trader.sell_limit(
                    state.no_token, 0.01, sell_size,
                    tick_size=state.tick_size, neg_risk=state.neg_risk,
                )
            )
            log.info("SELL NO (limit@$0.01): ref_bid=$%.4f size=%.2f -> %s", sell_price or 0, sell_size, result)
        _record_trade("SELL NO", sell_price or 0, sell_size, result)
        results.append({"side": "NO", "success": result.success, "size": sell_size, "price": sell_price, "error": result.error})
        if result.success:
            state.no_bought_price = None

    asyncio.create_task(_refresh_balances())
    if not results:
        return JSONResponse({"message": "No positions to sell"})
    return JSONResponse({"results": results})


@app.post("/cancel_all")
async def cancel_all_orders():
    """Cancel all resting orders."""
    if not trader:
        return JSONResponse({"error": "Trader not initialized"}, status_code=500)
    loop = asyncio.get_running_loop()
    ok = await loop.run_in_executor(None, trader.cancel_all)
    return JSONResponse({"success": ok})


@app.get("/state")
async def get_state():
    """Return current prices and balances."""
    remaining = ""
    if state.window_end:
        secs = max((state.window_end - datetime.now(timezone.utc)).total_seconds(), 0)
        remaining = f"{int(secs//60)}:{int(secs%60):02d}"
    return JSONResponse({
        "question": state.question,
        "yes_bid": state.yes_bid,
        "yes_ask": state.yes_ask,
        "no_bid": state.no_bid,
        "no_ask": state.no_ask,
        "balance": state.balance,
        "yes_balance": state.yes_balance,
        "no_balance": state.no_balance,
        "ws_connected": state.ws_connected,
        "trades": state.trades[-20:],
        "window_remaining": remaining,
    })


@app.get("/cache")
async def get_cache():
    """Fast in-memory cache of all display data — polled by UI every 1s."""
    remaining = ""
    if state.window_end:
        secs = max((state.window_end - datetime.now(timezone.utc)).total_seconds(), 0)
        remaining = f"{int(secs//60)}:{int(secs%60):02d}"
    return JSONResponse({
        # prices
        "yes_bid": state.yes_bid,
        "yes_ask": state.yes_ask,
        "no_bid": state.no_bid,
        "no_ask": state.no_ask,
        # balances
        "balance": state.balance,
        "yes_balance": state.yes_balance,
        "no_balance": state.no_balance,
        # token ids (for display)
        "yes_token": state.yes_token,
        "no_token": state.no_token,
        # market info
        "question": state.question,
        "condition_id": state.condition_id,
        "window_remaining": remaining,
        "window_end_ts": state.window_end.timestamp() if state.window_end else None,
        # ws status
        "ws_connected": state.ws_connected,
        "last_update": state.last_update,
        # position tracking
        "yes_bought_price": state.yes_bought_price,
        "no_bought_price": state.no_bought_price,
        # trigger config
        "stop_loss_cents": STOP_LOSS_CENTS,
        "take_profit_cents": TAKE_PROFIT_CENTS,
        "take_profit_ceil": TAKE_PROFIT_CEIL,
        "manual": MANUAL,
        # trade log
        "trades": state.trades[-20:],
    })


# ---------------------------------------------------------------------------
# HTML UI
# ---------------------------------------------------------------------------

@app.get("/", response_class=HTMLResponse)
async def index():
    return HTML_PAGE


HTML_PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Poly-v1 BTC 5m</title>
<style>
  :root { --bg: #0d1117; --card: #161b22; --border: #30363d; --green: #3fb950; --red: #f85149; --blue: #58a6ff; --text: #e6edf3; --muted: #8b949e; }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, monospace; background: var(--bg); color: var(--text); min-height: 100vh; padding: 16px; }
  .header { text-align: center; margin-bottom: 20px; }
  .header h1 { font-size: 18px; color: var(--blue); }
  .header .question { font-size: 14px; color: var(--muted); margin-top: 4px; word-break: break-word; }
  .ws-dot { display: inline-block; width: 8px; height: 8px; border-radius: 50%; margin-right: 6px; }
  .ws-dot.on { background: var(--green); }
  .ws-dot.off { background: var(--red); }
  .grid { display: grid; grid-template-columns: 1fr 1fr; gap: 12px; max-width: 600px; margin: 0 auto 16px; }
  .card { background: var(--card); border: 1px solid var(--border); border-radius: 8px; padding: 16px; text-align: center; }
  .card .label { font-size: 12px; color: var(--muted); text-transform: uppercase; letter-spacing: 1px; }
  .card .price { font-size: 32px; font-weight: 700; margin: 8px 0; font-variant-numeric: tabular-nums; }
  .card .sub { font-size: 13px; color: var(--muted); }
  .yes .price { color: var(--green); }
  .no .price { color: var(--red); }
  .controls { max-width: 600px; margin: 0 auto 16px; }
  .size-row { display: flex; align-items: center; justify-content: center; gap: 8px; margin-bottom: 12px; }
  .size-row label { color: var(--muted); font-size: 13px; }
  .size-row input { width: 80px; background: var(--card); border: 1px solid var(--border); color: var(--text); padding: 6px 10px; border-radius: 6px; font-size: 14px; text-align: center; }
  .btn-row { display: grid; grid-template-columns: 1fr 1fr 1fr; gap: 10px; }
  .btn { padding: 14px; border: none; border-radius: 8px; font-size: 15px; font-weight: 700; cursor: pointer; transition: opacity 0.15s; }
  .btn:hover { opacity: 0.85; }
  .btn:active { transform: scale(0.97); }
  .btn:disabled { opacity: 0.4; cursor: not-allowed; }
  .btn-up { background: var(--green); color: #000; }
  .btn-down { background: var(--red); color: #fff; }
  .btn-sell { background: #da8b00; color: #000; }
  .btn-cancel { background: var(--border); color: var(--text); }
  .balance-row { max-width: 600px; margin: 0 auto 16px; display: flex; justify-content: space-between; background: var(--card); border: 1px solid var(--border); border-radius: 8px; padding: 10px 16px; font-size: 13px; }
  .balance-row span { color: var(--muted); }
  .balance-row b { color: var(--text); }
  .trigger-row { max-width: 600px; margin: 0 auto 10px; display: flex; justify-content: space-between; background: var(--card); border: 1px solid var(--border); border-radius: 8px; padding: 8px 16px; font-size: 12px; }
  .trigger-row .trig-label { color: var(--muted); }
  .trigger-row .sl { color: var(--red); font-weight: 700; }
  .trigger-row .tp { color: var(--green); font-weight: 700; }
  .trigger-row .bought { color: var(--blue); font-weight: 700; }
  .log-box { max-width: 600px; margin: 0 auto; background: var(--card); border: 1px solid var(--border); border-radius: 8px; padding: 12px; max-height: 300px; overflow-y: auto; font-size: 12px; font-family: monospace; }
  .log-entry { padding: 3px 0; border-bottom: 1px solid var(--border); display: flex; gap: 8px; }
  .log-entry:last-child { border-bottom: none; }
  .log-time { color: var(--muted); min-width: 60px; }
  .log-side { font-weight: 700; min-width: 80px; }
  .log-side.buy { color: var(--green); }
  .log-side.sell { color: var(--red); }
  .log-detail { color: var(--muted); }
  .log-ok { color: var(--green); }
  .log-fail { color: var(--red); }
  .toast { position: fixed; top: 16px; right: 16px; padding: 10px 18px; border-radius: 8px; font-size: 13px; font-weight: 600; z-index: 999; opacity: 0; transition: opacity 0.3s; pointer-events: none; }
  .toast.show { opacity: 1; }
  .toast.ok { background: var(--green); color: #000; }
  .toast.err { background: var(--red); color: #fff; }
</style>
</head>
<body>

<div class="header">
  <h1><span class="ws-dot off" id="wsDot"></span>Poly-v1 BTC 5m</h1>
  <div class="question" id="question">Loading...</div>
  <div class="timer" id="timer" style="font-size:22px;font-weight:700;color:#58a6ff;margin-top:6px">&mdash;</div>
</div>

<div class="grid">
  <div class="card yes">
    <div class="label">YES (UP)</div>
    <div class="price" id="yesBid">&mdash;</div>
    <div class="sub">bid</div>
    <div class="price" id="yesAsk" style="font-size:20px;margin-top:4px">&mdash;</div>
    <div class="sub">ask</div>
  </div>
  <div class="card no">
    <div class="label">NO (DOWN)</div>
    <div class="price" id="noBid">&mdash;</div>
    <div class="sub">bid</div>
    <div class="price" id="noAsk" style="font-size:20px;margin-top:4px">&mdash;</div>
    <div class="sub">ask</div>
  </div>
</div>

<div class="balance-row">
  <span>USDC: <b id="balUsd">&mdash;</b></span>
  <span>YES: <b id="balYes">&mdash;</b></span>
  <span>NO: <b id="balNo">&mdash;</b></span>
</div>

<div class="trigger-row" id="triggerRow" style="display:none">
  <span class="trig-label">Bought: <span class="bought" id="trigBought">&mdash;</span></span>
  <span class="trig-label">SL: <span class="sl" id="trigSL">&mdash;</span></span>
  <span class="trig-label" id="trigTPLabel">TP: <span class="tp" id="trigTP">&mdash;</span></span>
  <span id="manualBadge" style="display:none;color:#da8b00;font-weight:700;font-size:11px">MANUAL</span>
</div>

<div class="controls">
  <div class="size-row">
    <label>Size:</label>
    <input type="number" id="tradeSize" value="" step="1" min="1">
    <label>$</label>
  </div>
  <div class="btn-row">
    <button class="btn btn-up" id="btnUp" onclick="buyUp()">BUY UP &#9650;</button>
    <button class="btn btn-down" id="btnDown" onclick="buyDown()">BUY DOWN &#9660;</button>
    <button class="btn btn-sell" id="btnSell" onclick="sellAll()">SELL ALL</button>
  </div>
  <div class="btn-row" style="margin-top:8px">
    <button class="btn btn-cancel" onclick="cancelAll()" style="grid-column: span 3">CANCEL ALL ORDERS</button>
  </div>
</div>

<div class="log-box" id="logBox"></div>
<div class="toast" id="toast"></div>

<script>
const DEFAULT_SIZE = """ + str(int(TRADE_SIZE)) + """;
document.getElementById('tradeSize').value = DEFAULT_SIZE;

function getSize() { return parseFloat(document.getElementById('tradeSize').value) || DEFAULT_SIZE; }

function showToast(msg, ok) {
  const t = document.getElementById('toast');
  t.textContent = msg;
  t.className = 'toast show ' + (ok ? 'ok' : 'err');
  setTimeout(() => t.className = 'toast', 2000);
}

function fmt(v) { return v != null ? v.toFixed(2) : '\\u2014'; }
function fmtBal(v) { return v != null ? v.toFixed(2) : '\\u2014'; }

function updateUI(d) {
  document.getElementById('yesBid').textContent = fmt(d.yes_bid);
  document.getElementById('yesAsk').textContent = fmt(d.yes_ask);
  document.getElementById('noBid').textContent = fmt(d.no_bid);
  document.getElementById('noAsk').textContent = fmt(d.no_ask);
  document.getElementById('balUsd').textContent = '$' + fmtBal(d.balance);
  document.getElementById('balYes').textContent = fmtBal(d.yes_balance);
  document.getElementById('balNo').textContent = fmtBal(d.no_balance);
  if (d.question) document.getElementById('question').textContent = d.question;
  const dot = document.getElementById('wsDot');
  dot.className = 'ws-dot ' + (d.ws_connected ? 'on' : 'off');
  renderLog(d.trades || []);
  // Trigger info
  const bp = d.yes_bought_price || d.no_bought_price;
  const trigRow = document.getElementById('triggerRow');
  if (bp != null) {
    trigRow.style.display = 'flex';
    const side = d.yes_bought_price != null ? 'YES' : 'NO';
    const sl = bp - (d.stop_loss_cents || 10) / 100;
    const tp = Math.min((d.take_profit_ceil || 95) / 100, bp + (d.take_profit_cents || 15) / 100);
    document.getElementById('trigBought').textContent = side + ' @ ' + bp.toFixed(2);
    document.getElementById('trigSL').textContent = sl.toFixed(2);
    document.getElementById('trigTP').textContent = tp.toFixed(2);
    document.getElementById('trigTPLabel').style.opacity = d.manual ? '0.35' : '1';
    document.getElementById('manualBadge').style.display = d.manual ? 'inline' : 'none';
  } else {
    trigRow.style.display = 'none';
  }}

function renderLog(trades) {
  const box = document.getElementById('logBox');
  box.innerHTML = trades.slice().reverse().map(t => {
    const cls = t.side.startsWith('BUY') ? 'buy' : 'sell';
    const ok = t.success ? '<span class="log-ok">OK</span>' : '<span class="log-fail">FAIL</span>';
    const detail = t.error ? t.error.substring(0,60) : (t.order_id ? t.order_id.substring(0,12) : '');
    return '<div class="log-entry"><span class="log-time">' + t.time + '</span><span class="log-side '+cls+'">' + t.side + '</span><span>$'+t.price.toFixed(2)+' x'+t.size+'</span>' + ok + '<span class="log-detail">' + detail + '</span></div>';
  }).join('');
}

// Poll /cache every 1s
let _windowEndTs = null;
async function pollCache() {
  try {
    const res = await fetch('/cache');
    if (!res.ok) return;
    const d = await res.json();
    if (d.window_end_ts) _windowEndTs = d.window_end_ts;
    updateUI(d);
  } catch {}
}
pollCache();
setInterval(pollCache, 1000);

// Client-side countdown timer — never freezes
setInterval(() => {
  if (_windowEndTs) {
    const secs = Math.max(_windowEndTs - Date.now() / 1000, 0);
    const m = Math.floor(secs / 60);
    const s = Math.floor(secs % 60);
    document.getElementById('timer').textContent = m + ':' + String(s).padStart(2, '0');
  }
}, 500);

async function post(url, body) {
  const res = await fetch(url, { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify(body) });
  return res.json();
}

async function buyUp() {
  const btn = document.getElementById('btnUp');
  btn.disabled = true;
  try {
    const r = await post('/buy_up', {size: getSize()});
    showToast(r.success ? 'BUY UP OK @ $'+r.price.toFixed(2) : 'FAIL: '+r.error, r.success);
  } catch(e) { showToast('Error: '+e, false); }
  btn.disabled = false;
}

async function buyDown() {
  const btn = document.getElementById('btnDown');
  btn.disabled = true;
  try {
    const r = await post('/buy_down', {size: getSize()});
    showToast(r.success ? 'BUY DOWN OK @ $'+r.price.toFixed(2) : 'FAIL: '+r.error, r.success);
  } catch(e) { showToast('Error: '+e, false); }
  btn.disabled = false;
}

async function sellAll() {
  const btn = document.getElementById('btnSell');
  btn.disabled = true;
  try {
    const r = await post('/sell_all', {});
    if (r.results) {
      const ok = r.results.every(x => x.success);
      showToast(ok ? 'SOLD ALL' : 'Partial sell \\u2014 check log', ok);
    } else {
      showToast(r.message || 'Nothing to sell', true);
    }
  } catch(e) { showToast('Error: '+e, false); }
  btn.disabled = false;
}

async function cancelAll() {
  try {
    const r = await post('/cancel_all', {});
    showToast(r.success ? 'Cancelled all' : 'Cancel failed', r.success);
  } catch(e) { showToast('Error: '+e, false); }
}
</script>
</body>
</html>
"""


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=PORT, log_level="info")

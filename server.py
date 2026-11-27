#!/usr/bin/env python3
"""
Stockity TradingView-Style Web Dashboard & WebSocket Engine
Backend server powering real-time ticks, historical infinite-scroll pagination, and 1-minute deal execution.
"""

import asyncio
from datetime import datetime, timezone
import json
import os
import sys
import time
from typing import Any, Dict, List, Optional, Set
from urllib.parse import quote
from zoneinfo import ZoneInfo

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, HTMLResponse
from fastapi.staticfiles import StaticFiles
import httpx
import uvicorn
import websockets

DEFAULT_AUTH_FILE = "auth.json"
DEFAULT_PAIR = "Z-CRY/IDX"
API_BASE_URL = "https://api.stockity.com"
WS_AS_URL = "wss://as.stockity.com/"
WS_PHX_URL = "wss://ws.stockity.com/?v=2&vsn=2.0.0"
USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/122.0.0.0 Safari/537.36"
)
WIB_TZ = ZoneInfo("Asia/Jakarta")

TIMEFRAME_CONFIG = {
    "1s": {"frame": 1, "interval": 15, "unit_ms": 60 * 1000},
    "5s": {"frame": 5, "interval": 1, "unit_ms": 3600 * 1000},
    "15s": {"frame": 15, "interval": 4, "unit_ms": 3600 * 1000},
    "30s": {"frame": 30, "interval": 12, "unit_ms": 3600 * 1000},
    "1m": {"frame": 60, "interval": 24, "unit_ms": 3600 * 1000},
    "5m": {"frame": 300, "interval": 4, "unit_ms": 86400 * 1000},
    "15m": {"frame": 900, "interval": 12, "unit_ms": 86400 * 1000},
    "1h": {"frame": 3600, "interval": 48, "unit_ms": 86400 * 1000},
}


def to_wib(raw_ts: Optional[str]) -> str:
    if not raw_ts:
        return ""
    try:
        dt = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
        return dt.astimezone(WIB_TZ).strftime("%Y-%m-%d %H:%M:%S WIB")
    except Exception:
        return str(raw_ts)


# Global state
app = FastAPI(title="Stockity TradingView UI")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

os.makedirs("static", exist_ok=True)
app.mount("/static", StaticFiles(directory="static"), name="static")

active_clients: Set[WebSocket] = set()
latest_tick: Dict[str, Any] = {}
latest_sentiment: Dict[str, int] = {"call": 50, "put": 50}
auth_state: Dict[str, Any] = {}


def load_auth() -> Dict[str, Any]:
    global auth_state
    if not os.path.exists(DEFAULT_AUTH_FILE):
        from login import StockityClient

        client = StockityClient()
        session_data = client.extract_full_session(
            email="panjij0987@gmail.com", password="Kontol@1224"
        )
        with open(DEFAULT_AUTH_FILE, "w", encoding="utf-8") as f:
            json.dump(session_data, f, indent=2)

    with open(DEFAULT_AUTH_FILE, "r", encoding="utf-8") as f:
        auth_state = json.load(f)
    return auth_state


def get_headers() -> Dict[str, str]:
    auth = auth_state.get("auth", {})
    token = auth.get("authtoken", "")
    dev_id = auth.get("device_id", "")
    return {
        "Origin": "https://stockity.com",
        "User-Agent": USER_AGENT,
        "Authorization-Token": token,
        "Device-Id": dev_id,
        "Device-Type": "web",
        "Cookie": f"authtoken={token}; device_id={dev_id}; device_type=web; locale=id",
    }


async def broadcast(message: Dict[str, Any]):
    if not active_clients:
        return
    dead = set()
    payload = json.dumps(message)
    for ws in active_clients:
        try:
            await ws.send_text(payload)
        except Exception:
            dead.add(ws)
    for ws in dead:
        active_clients.discard(ws)


async def bg_asset_stream_worker():
    """Background worker connecting to wss://as.stockity.com/ to stream ticks."""
    global latest_tick
    while True:
        try:
            headers = get_headers()
            async with websockets.connect(WS_AS_URL, extra_headers=headers) as ws:
                await ws.send(
                    json.dumps(
                        {"action": "subscribe", "event_type": "reconnect_request"}
                    )
                )
                await ws.send(
                    json.dumps({"action": "subscribe", "rics": [DEFAULT_PAIR]})
                )
                while True:
                    raw = await ws.recv()
                    try:
                        msg = json.loads(raw)
                    except Exception:
                        continue
                    data_list = msg.get("data")
                    if not isinstance(data_list, list):
                        continue
                    for item in data_list:
                        assets = item.get("assets", [])
                        for a in assets:
                            if a.get("ric") == DEFAULT_PAIR:
                                raw_ts = (
                                    a.get("created_at_with_millis")
                                    or a.get("created_at")
                                )
                                rate_val = float(a.get("rate", 0.0))
                                bid_val = float(a.get("bid", rate_val))
                                ask_val = float(a.get("ask", rate_val))

                                # Calculate epoch seconds for TradingView chart
                                try:
                                    dt = datetime.fromisoformat(
                                        raw_ts.replace("Z", "+00:00")
                                    )
                                    epoch_sec = int(dt.timestamp())
                                except Exception:
                                    epoch_sec = int(time.time())

                                tick = {
                                    "ric": a.get("ric"),
                                    "rate": rate_val,
                                    "bid": bid_val,
                                    "ask": ask_val,
                                    "time": epoch_sec,
                                    "time_wib": to_wib(raw_ts),
                                    "timestamp_raw": raw_ts,
                                    "sentiment": latest_sentiment,
                                }
                                latest_tick = tick
                                await broadcast({"type": "tick", "data": tick})
        except Exception as e:
            await asyncio.sleep(2.0)


async def bg_phoenix_stream_worker():
    """Background worker connecting to Phoenix socket for sentiment and deal updates."""
    global latest_sentiment
    while True:
        try:
            headers = get_headers()
            async with websockets.connect(WS_PHX_URL, extra_headers=headers) as ws:
                await ws.send(
                    json.dumps(
                        {
                            "topic": "connection",
                            "event": "phx_join",
                            "payload": {},
                            "ref": "1",
                            "join_ref": "1",
                        }
                    )
                )
                await ws.send(
                    json.dumps(
                        {
                            "topic": f"asset:{DEFAULT_PAIR}",
                            "event": "phx_join",
                            "payload": {},
                            "ref": "2",
                            "join_ref": "2",
                        }
                    )
                )
                while True:
                    raw = await ws.recv()
                    try:
                        msg = json.loads(raw)
                    except Exception:
                        continue
                    event = msg.get("event")
                    payload = msg.get("payload", {})
                    if event == "majority_opinion":
                        call_pct = payload.get("call", 50)
                        put_pct = payload.get("put", 50)
                        latest_sentiment = {"call": call_pct, "put": put_pct}
                        await broadcast(
                            {"type": "sentiment", "data": latest_sentiment}
                        )
        except Exception as e:
            await asyncio.sleep(2.0)


@app.on_event("startup")
async def startup_event():
    load_auth()
    asyncio.create_task(bg_asset_stream_worker())
    asyncio.create_task(bg_phoenix_stream_worker())


@app.get("/")
def get_index():
    return FileResponse("index.html")


@app.get("/api/balance")
def get_balance():
    try:
        r = httpx.get(
            f"{API_BASE_URL}/bank/v1/read?locale=id",
            headers=get_headers(),
            timeout=10.0,
        )
        return r.json()
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/history")
def get_history(
    timeframe: str = Query("1s", description="1s, 5s, 15s, 30s, 1m, 5m"),
    limit: int = Query(100, ge=10, le=2000),
    before_ts: Optional[int] = Query(None, description="Epoch seconds anchor"),
):
    """
    Returns historical ticks or candles formatted specifically for TradingView Lightweight Charts.
    """
    tf_key = timeframe.lower()
    if tf_key not in TIMEFRAME_CONFIG:
        raise HTTPException(status_code=400, detail=f"Invalid timeframe: {timeframe}")

    conf = TIMEFRAME_CONFIG[tf_key]
    frame = conf["frame"]
    interval = conf["interval"]
    unit_ms = conf["unit_ms"]
    chunk_ms = interval * unit_ms

    if before_ts:
        current_ms = (before_ts - 1) * 1000
    else:
        current_ms = int(datetime.now(timezone.utc).timestamp() * 1000)

    headers = get_headers()
    collected: List[Dict[str, Any]] = []
    fetched_chunks = set()

    encoded_ric = quote(DEFAULT_PAIR, safe="")

    while len(collected) < limit:
        aligned_ms = (current_ms // chunk_ms) * chunk_ms
        aligned_dt = datetime.fromtimestamp(
            aligned_ms / 1000, tz=timezone.utc
        ).strftime("%Y-%m-%dT%H:%M:%S")

        if aligned_dt in fetched_chunks:
            current_ms -= chunk_ms
            aligned_ms = (current_ms // chunk_ms) * chunk_ms
            aligned_dt = datetime.fromtimestamp(
                aligned_ms / 1000, tz=timezone.utc
            ).strftime("%Y-%m-%dT%H:%M:%S")

        fetched_chunks.add(aligned_dt)

        url = f"{API_BASE_URL}/candles/v1/{encoded_ric}/{aligned_dt}/{frame}?locale=id"
        try:
            r = httpx.get(url, headers=headers, timeout=12.0)
            if r.status_code != 200:
                break
            batch = r.json().get("data", [])
        except Exception:
            break

        if not batch:
            current_ms -= chunk_ms
            if len(fetched_chunks) > 30:
                break
            continue

        for item in reversed(batch):
            raw_ts = item.get("created_at", "")
            try:
                dt = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
                epoch_sec = int(dt.timestamp())
            except Exception:
                epoch_sec = 0

            if before_ts and epoch_sec >= before_ts:
                continue
            o = float(item.get("open", 0.0))
            h = float(item.get("high", 0.0))
            l = float(item.get("low", 0.0))
            c = float(item.get("close", 0.0))

            candle = {
                "time": epoch_sec,
                "open": o,
                "high": h,
                "low": l,
                "close": c,
                "rate": c,
                "time_wib": to_wib(raw_ts),
                "timestamp_raw": raw_ts,
            }
            collected.append(candle)
            if len(collected) >= limit:
                break

        current_ms = aligned_ms - 1000

    collected.reverse()

    # Deduplicate by time
    unique_candles = []
    seen_times = set()
    for c in collected:
        if c["time"] not in seen_times:
            seen_times.add(c["time"])
            unique_candles.append(c)

    return {
        "pair": DEFAULT_PAIR,
        "timeframe": timeframe,
        "count": len(unique_candles),
        "data": unique_candles,
    }


@app.get("/api/deals")
def get_deals(account_type: str = "demo"):
    try:
        r = httpx.get(
            f"{API_BASE_URL}/bo-deals-history/v3/deals/trade?type={account_type}&locale=id",
            headers=get_headers(),
            timeout=10.0,
        )
        return r.json().get("data", {}).get("standard_trade_deals", [])
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/api/trade")
async def place_trade(payload: Dict[str, Any]):
    """
    Executes a 1-minute BUY or SELL order over Phoenix WebSocket.
    """
    trend = payload.get("trend", "call").lower()
    trend = "call" if trend in ["call", "buy", "naik"] else "put"
    amount = int(payload.get("amount", 1400000))
    if amount < 100000:
        amount = amount * 100
    account_type = payload.get("account_type", "demo").lower()

    # Get synchronized server time
    try:
        r = httpx.get(
            f"{API_BASE_URL}/platform/time?locale=id",
            headers=get_headers(),
            timeout=5.0,
        )
        server_ts = r.json().get("data", {}).get("time", int(time.time()))
    except Exception:
        server_ts = int(time.time())

    next_minute = ((server_ts // 60) + 1) * 60
    rem = next_minute - server_ts
    expire_ts = (next_minute + 60) if rem < 35 else next_minute
    headers = get_headers()
    deal_opened = None

    try:
        async with websockets.connect(WS_PHX_URL, extra_headers=headers) as ws:
            await ws.send(
                json.dumps(
                    {
                        "topic": "connection",
                        "event": "phx_join",
                        "payload": {},
                        "ref": "1",
                        "join_ref": "1",
                    }
                )
            )
            await ws.send(
                json.dumps(
                    {
                        "topic": "bo",
                        "event": "phx_join",
                        "payload": {},
                        "ref": "2",
                        "join_ref": "2",
                    }
                )
            )
            for _ in range(2):
                await ws.recv()

            deal_payload = {
                "amount": amount,
                "created_at": server_ts,
                "deal_type": account_type,
                "expire_at": expire_ts,
                "option_type": "turbo",
                "trend": trend,
                "tournament_id": None,
                "is_state": False,
                "ric": DEFAULT_PAIR,
            }

            msg = {
                "topic": "bo",
                "event": "create",
                "payload": deal_payload,
                "ref": "3",
                "join_ref": "2",
            }
            await ws.send(json.dumps(msg))

            deadline = time.time() + 6.0
            while time.time() < deadline:
                raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
                res = json.loads(raw)
                if res.get("ref") == "3" and res.get("payload", {}).get(
                    "status"
                ) == "error":
                    raise RuntimeError(f"Order error: {res.get('payload')}")
                if res.get("event") == "opened":
                    deal_opened = res.get("payload", {})
                    break
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

    if not deal_opened:
        raise HTTPException(
            status_code=500, detail="Failed to receive deal confirmation"
        )

    # Format response
    deal_opened["time_wib_open"] = to_wib(deal_opened.get("created_at"))
    deal_opened["time_wib_expire"] = to_wib(
        deal_opened.get("close_quote_created_at")
    )
    deal_opened["expire_epoch"] = expire_ts

    # Broadcast to all connected clients
    await broadcast({"type": "deal_opened", "data": deal_opened})
    return deal_opened


@app.get("/api/deal_result/{deal_id}")
def check_deal_result(deal_id: int, account_type: str = "demo"):
    try:
        r = httpx.get(
            f"{API_BASE_URL}/bo-deals-history/v3/deals/trade?type={account_type}&locale=id",
            headers=get_headers(),
            timeout=10.0,
        )
        deals = (
            r.json().get("data", {}).get("standard_trade_deals", [])
        )
        for d in deals:
            if d.get("id") == deal_id:
                d["finished_at_wib"] = to_wib(d.get("finished_at"))
                return d
        return {"status": "pending"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    active_clients.add(ws)
    # Send initial state
    if latest_tick:
        await ws.send_text(json.dumps({"type": "tick", "data": latest_tick}))
    await ws.send_text(
        json.dumps({"type": "sentiment", "data": latest_sentiment})
    )
    try:
        while True:
            # Keep alive
            data = await ws.receive_text()
    except WebSocketDisconnect:
        active_clients.discard(ws)


if __name__ == "__main__":
    uvicorn.run("server:app", host="127.0.0.1", port=8000, reload=False)

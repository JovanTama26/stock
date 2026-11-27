#!/usr/bin/env python3
"""
Stockity Real-Time Crypto IDX Tick Streamer
Connects to wss://as.stockity.com/ and streams live price ticks for Crypto IDX (Z-CRY/IDX).
"""

import argparse
import asyncio
from datetime import datetime
import json
import os
import signal
import sys
import time
from typing import Callable, Dict, List, Optional
from zoneinfo import ZoneInfo

WIB_TZ = ZoneInfo("Asia/Jakarta")


def to_wib(raw_ts: Optional[str]) -> str:
    """Convert ISO UTC timestamp string to human-readable WIB (Asia/Jakarta, UTC+7)."""
    if not raw_ts:
        return ""
    try:
        dt = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
        dt_wib = dt.astimezone(WIB_TZ)
        return dt_wib.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] + " WIB"
    except Exception:
        return str(raw_ts)
import websockets

DEFAULT_AUTH_FILE = "auth.json"
DEFAULT_PAIR = "Z-CRY/IDX"
WS_AS_URL = "wss://as.stockity.com/"
WS_PHX_URL = "wss://ws.stockity.com/?v=2&vsn=2.0.0"
USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/122.0.0.0 Safari/537.36"
)


class CryptoIDXStreamer:
    def __init__(
        self,
        auth_file: str = DEFAULT_AUTH_FILE,
        pair: str = DEFAULT_PAIR,
        include_sentiment: bool = True,
        on_tick: Optional[Callable[[Dict], None]] = None,
        on_sentiment: Optional[Callable[[Dict], None]] = None,
    ):
        self.auth_file = auth_file
        self.pair = pair
        self.include_sentiment = include_sentiment
        self.on_tick = on_tick
        self.on_sentiment = on_sentiment

        self.authtoken: str = ""
        self.device_id: str = ""
        self.running: bool = False
        self.tick_count: int = 0
        self.latest_sentiment: Dict[str, int] = {"call": 50, "put": 50}

        self._load_credentials()

    def _load_credentials(self) -> None:
        """Load auth token and device id from auth.json, or prompt login."""
        if not os.path.exists(self.auth_file):
            print(f"[*] {self.auth_file} not found. Running login.py to authenticate...")
            try:
                from login import StockityClient

                client = StockityClient()
                session_data = client.extract_full_session(
                    email="panjij0987@gmail.com", password="Kontol@1224"
                )
                with open(self.auth_file, "w", encoding="utf-8") as f:
                    json.dump(session_data, f, indent=2)
                print(f"[+] Login succeeded and saved to {self.auth_file}")
            except Exception as e:
                raise RuntimeError(
                    f"Could not load or auto-generate {self.auth_file}: {e}"
                )

        with open(self.auth_file, "r", encoding="utf-8") as f:
            data = json.load(f)

        auth = data.get("auth", {})
        self.authtoken = auth.get("authtoken") or ""
        self.device_id = auth.get("device_id") or ""

        if not self.authtoken:
            raise ValueError(f"No authtoken found in {self.auth_file}")

    def _get_headers(self) -> Dict[str, str]:
        return {
            "Origin": "https://stockity.com",
            "User-Agent": USER_AGENT,
            "Authorization-Token": self.authtoken,
            "Cookie": (
                f"authtoken={self.authtoken}; "
                f"device_id={self.device_id}; "
                f"device_type=web; locale=id"
            ),
        }

    async def _stream_ticks(self, max_ticks: int = 0) -> None:
        """Connect to wss://as.stockity.com/ and consume asset quote ticks."""
        headers = self._get_headers()
        backoff = 1.0

        while self.running:
            try:
                print(f"[*] Connecting to Asset Stream: {WS_AS_URL} ...")
                async with websockets.connect(
                    WS_AS_URL, extra_headers=headers
                ) as ws:
                    print(f"[+] Connected to {WS_AS_URL}")
                    backoff = 1.0

                    # 1. Reconnect sync frame
                    await ws.send(
                        json.dumps(
                            {
                                "action": "subscribe",
                                "event_type": "reconnect_request",
                            }
                        )
                    )

                    # 2. Subscribe to desired pair
                    sub_msg = {"action": "subscribe", "rics": [self.pair]}
                    await ws.send(json.dumps(sub_msg))
                    print(f"[+] Subscribed to tick stream for: {self.pair}")

                    while self.running:
                        raw = await ws.recv()
                        try:
                            msg = json.loads(raw)
                        except Exception:
                            continue

                        # Check for tick data
                        data_list = msg.get("data")
                        if not isinstance(data_list, list):
                            continue

                        for item in data_list:
                            assets = item.get("assets", [])
                            for asset in assets:
                                if asset.get("ric") == self.pair:
                                    self.tick_count += 1
                                    raw_ts = asset.get("created_at_with_millis") or asset.get("created_at")
                                    wib_ts = to_wib(raw_ts)
                                    tick_info = {
                                        "ric": asset.get("ric"),
                                        "rate": asset.get("rate"),
                                        "bid": asset.get("bid"),
                                        "ask": asset.get("ask"),
                                        "precision": asset.get("precision", 10),
                                        "time_wib": wib_ts,
                                        "timestamp": wib_ts,
                                        "timestamp_raw": raw_ts,
                                        "sent_at": asset.get("sent_at"),
                                        "provider_time": asset.get("provider_time"),
                                        "call_percent": self.latest_sentiment.get("call"),
                                        "put_percent": self.latest_sentiment.get("put"),
                                    }
                                    if self.on_tick:
                                        self.on_tick(tick_info)
                                    else:
                                        self._default_print_tick(tick_info)

                                    if (
                                        max_ticks > 0
                                        and self.tick_count >= max_ticks
                                    ):
                                        self.running = False
                                        return

            except (websockets.exceptions.ConnectionClosed, OSError) as e:
                if not self.running:
                    break
                print(f"[!] Tick socket disconnected ({e}). Reconnecting in {backoff:.1f}s...")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 1.5, 15.0)
            except Exception as e:
                if not self.running:
                    break
                print(f"[!] Unexpected error in tick socket: {e}")
                await asyncio.sleep(backoff)

    async def _stream_sentiment(self) -> None:
        """Connect to wss://ws.stockity.com/ to stream call/put sentiment & deals."""
        headers = self._get_headers()
        backoff = 2.0

        while self.running:
            try:
                async with websockets.connect(
                    WS_PHX_URL, extra_headers=headers
                ) as ws:
                    # Join connection channel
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
                    # Join asset channel
                    await ws.send(
                        json.dumps(
                            {
                                "topic": f"asset:{self.pair}",
                                "event": "phx_join",
                                "payload": {},
                                "ref": "2",
                                "join_ref": "2",
                            }
                        )
                    )

                    while self.running:
                        raw = await ws.recv()
                        try:
                            msg = json.loads(raw)
                        except Exception:
                            continue

                        event = msg.get("event")
                        payload = msg.get("payload", {})

                        if event == "majority_opinion":
                            call = payload.get("call", 50)
                            put = payload.get("put", 50)
                            self.latest_sentiment = {"call": call, "put": put}
                            if self.on_sentiment:
                                self.on_sentiment(
                                    {
                                        "pair": self.pair,
                                        "call": call,
                                        "put": put,
                                    }
                                )
            except Exception:
                if not self.running:
                    break
                await asyncio.sleep(backoff)

    def _default_print_tick(self, tick: Dict) -> None:
        rate = tick.get("rate")
        bid = tick.get("bid")
        ask = tick.get("ask")
        ts = tick.get("timestamp", "")
        call = tick.get("call_percent")
        put = tick.get("put_percent")

        sentiment_str = f" | Sentiment: {call}% CALL / {put}% PUT" if call is not None else ""
        print(
            f"[{tick.get('ric')}] #{self.tick_count:<4d} "
            f"Rate: {rate:<15.8f} "
            f"Bid: {bid:<15.8f} "
            f"Ask: {ask:<15.8f} "
            f"Time: {ts}{sentiment_str}"
        )

    async def run_async(self, max_ticks: int = 0) -> None:
        self.running = True
        tasks = [self._stream_ticks(max_ticks=max_ticks)]
        if self.include_sentiment:
            tasks.append(self._stream_sentiment())
        await asyncio.gather(*tasks)

    def stop(self) -> None:
        self.running = False


def main():
    parser = argparse.ArgumentParser(
        description="Stream real-time ticks for Crypto IDX (Z-CRY/IDX) from Stockity WebSocket."
    )
    parser.add_argument(
        "--pair",
        "-p",
        default=DEFAULT_PAIR,
        help=f"Asset symbol/RIC to stream (default: {DEFAULT_PAIR})",
    )
    parser.add_argument(
        "--auth-file",
        "-a",
        default=DEFAULT_AUTH_FILE,
        help=f"Path to auth.json file (default: {DEFAULT_AUTH_FILE})",
    )
    parser.add_argument(
        "--count",
        "-c",
        type=int,
        default=0,
        help="Number of ticks to capture before exiting (default: 0 = continuous)",
    )
    parser.add_argument(
        "--save-json",
        "-s",
        default=None,
        help="Optional path to save received ticks to a JSON file upon exit",
    )
    parser.add_argument(
        "--no-sentiment",
        action="store_true",
        help="Disable auxiliary Phoenix sentiment channel (CALL/PUT percentage)",
    )

    args = parser.parse_args()

    captured_ticks: List[Dict] = []

    def handle_tick(tick: Dict):
        captured_ticks.append(tick)
        rate = tick.get("rate")
        bid = tick.get("bid")
        ask = tick.get("ask")
        ts = tick.get("timestamp", "")
        call = tick.get("call_percent")
        put = tick.get("put_percent")
        idx = len(captured_ticks)
        sentiment_str = f" | Sentiment: {call}% CALL / {put}% PUT" if call is not None else ""
        print(
            f"[{tick.get('ric')}] #{idx:<4d} "
            f"Rate: {rate:<15.8f} "
            f"Bid: {bid:<15.8f} "
            f"Ask: {ask:<15.8f} "
            f"Time: {ts}{sentiment_str}"
        )

    streamer = CryptoIDXStreamer(
        auth_file=args.auth_file,
        pair=args.pair,
        include_sentiment=not args.no_sentiment,
        on_tick=handle_tick,
    )
    try:
        asyncio.run(streamer.run_async(max_ticks=args.count))
    except KeyboardInterrupt:
        print("\n[*] Stream stopped by user.")
    finally:
        streamer.stop()

    if args.save_json and captured_ticks:
        out_file = os.path.abspath(args.save_json)
        with open(out_file, "w", encoding="utf-8") as f:
            json.dump(captured_ticks, f, indent=2)
        print(f"[+] Saved {len(captured_ticks)} ticks to {out_file}")


if __name__ == "__main__":
    main()

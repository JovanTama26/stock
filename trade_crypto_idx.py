#!/usr/bin/env python3
"""
Stockity Real-Time Trade Execution & Resolution Tracker for Crypto IDX (Z-CRY/IDX)
Executes 1-minute BUY (CALL) / SELL (PUT) deals via WebSocket and tracks live resolution (WIN/LOSE).
"""

import argparse
import asyncio
from datetime import datetime
import json
import os
import sys
import time
from typing import Any, Dict, Optional
from zoneinfo import ZoneInfo

import httpx
import websockets

DEFAULT_AUTH_FILE = "auth.json"
DEFAULT_PAIR = "Z-CRY/IDX"
WS_PHX_URL = "wss://ws.stockity.com/?v=2&vsn=2.0.0"
WS_AS_URL = "wss://as.stockity.com/"
API_BASE_URL = "https://api.stockity.com"
USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/122.0.0.0 Safari/537.36"
)
WIB_TZ = ZoneInfo("Asia/Jakarta")


def to_wib(raw_ts: Optional[str]) -> str:
    if not raw_ts:
        return ""
    try:
        dt = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
        return dt.astimezone(WIB_TZ).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] + " WIB"
    except Exception:
        return str(raw_ts)


class StockityTrader:
    def __init__(
        self,
        auth_file: str = DEFAULT_AUTH_FILE,
        pair: str = DEFAULT_PAIR,
        account_type: str = "demo",
    ):
        self.auth_file = auth_file
        self.pair = pair
        self.account_type = account_type.lower()
        self.authtoken: str = ""
        self.device_id: str = ""
        self.user_id: str = ""

        self._load_auth()

    def _load_auth(self) -> None:
        if not os.path.exists(self.auth_file):
            print(f"[*] {self.auth_file} not found. Running login.py to authenticate...")
            from login import StockityClient

            client = StockityClient()
            data = client.extract_full_session(
                email="panjij0987@gmail.com", password="Kontol@1224"
            )
            with open(self.auth_file, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2)

        with open(self.auth_file, "r", encoding="utf-8") as f:
            auth_data = json.load(f)

        auth = auth_data.get("auth", {})
        self.authtoken = auth.get("authtoken") or ""
        self.device_id = auth.get("device_id") or ""
        self.user_id = auth.get("user_id") or ""

        if not self.authtoken:
            raise ValueError("Authtoken not found in auth.json")

    def _get_headers(self) -> Dict[str, str]:
        return {
            "Origin": "https://stockity.com",
            "User-Agent": USER_AGENT,
            "Authorization-Token": self.authtoken,
            "Device-Id": self.device_id,
            "Device-Type": "web",
            "Cookie": (
                f"authtoken={self.authtoken}; "
                f"device_id={self.device_id}; "
                f"device_type=web; locale=id"
            ),
        }

    def get_server_time(self) -> int:
        """Fetch synchronized server time in seconds."""
        try:
            r = httpx.get(
                f"{API_BASE_URL}/platform/time?locale=id",
                headers=self._get_headers(),
                timeout=10.0,
            )
            return r.json().get("data", {}).get("time", int(time.time()))
        except Exception:
            return int(time.time())

    def get_deal_from_history(self, deal_id: int, uuid_str: str) -> Optional[Dict]:
        """Fetch deal status and final result from bo-deals-history."""
        try:
            r = httpx.get(
                f"{API_BASE_URL}/bo-deals-history/v3/deals/trade?type={self.account_type}&locale=id",
                headers=self._get_headers(),
                timeout=15.0,
            )
            deals = (
                r.json()
                .get("data", {})
                .get("standard_trade_deals", [])
            )
            for d in deals:
                if d.get("id") == deal_id or d.get("uuid") == uuid_str:
                    return d
        except Exception as e:
            print(f"[!] Warning fetching deal history: {e}")
        return None

    def get_balance(self) -> Dict[str, Any]:
        """Fetch updated account balance."""
        try:
            r = httpx.get(
                f"{API_BASE_URL}/bank/v1/read?locale=id",
                headers=self._get_headers(),
                timeout=10.0,
            )
            accounts = r.json().get("data", [])
            for a in accounts:
                if a.get("account_type") == self.account_type:
                    return a
        except Exception:
            pass
        return {}

    async def execute_trade(
        self,
        trend: str,
        amount: int = 1400000,
        duration_mode: str = "turbo",
    ) -> Dict[str, Any]:
        """
        Executes a deal and monitors it until final win/lose resolution.
        trend: 'call' (BUY / NAIK) or 'put' (SELL / TURUN)
        amount: in micro-units (1400000 = Rp 14.000)
        """
        trend = "call" if trend.lower() in ["call", "buy", "naik", "up"] else "put"
        headers = self._get_headers()

        # 1. Synchronize server time & calculate 1-minute expiry
        server_ts = self.get_server_time()
        next_minute = ((server_ts // 60) + 1) * 60
        rem = next_minute - server_ts
        if rem < 35:
            expire_ts = next_minute + 60
        else:
            expire_ts = next_minute

        total_duration = expire_ts - server_ts
        wib_open = datetime.fromtimestamp(server_ts, tz=WIB_TZ).strftime(
            "%Y-%m-%d %H:%M:%S WIB"
        )
        wib_expire = datetime.fromtimestamp(expire_ts, tz=WIB_TZ).strftime(
            "%Y-%m-%d %H:%M:%S WIB"
        )

        direction_label = "BUY (CALL - NAIK)" if trend == "call" else "SELL (PUT - TURUN)"
        currency_amt = amount / 100.0

        print("=" * 65)
        print(f"[*] STOCKITY 1-MINUTE DEAL EXECUTION")
        print("=" * 65)
        print(f"    Asset       : {self.pair} (Crypto IDX)")
        print(f"    Direction   : {direction_label}")
        print(f"    Account     : {self.account_type.upper()}")
        print(f"    Amount      : Rp {currency_amt:,.0f} ({amount} units)")
        print(f"    Server Time : {wib_open}")
        print(f"    Expiry Time : {wib_expire} (~{total_duration}s remaining)")
        print("=" * 65)

        # 2. Connect to Phoenix Socket & create deal
        print(f"[*] Connecting to Phoenix socket {WS_PHX_URL} ...")
        deal_opened = None

        async with websockets.connect(WS_PHX_URL, extra_headers=headers) as ws:
            # Join connection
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
            # Join bo channel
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

            # Wait for joins
            for _ in range(2):
                await ws.recv()

            deal_payload = {
                "amount": amount,
                "created_at": server_ts,
                "deal_type": self.account_type,
                "expire_at": expire_ts,
                "option_type": duration_mode,
                "trend": trend,
                "tournament_id": None,
                "is_state": False,
                "ric": self.pair,
            }

            create_frame = {
                "topic": "bo",
                "event": "create",
                "payload": deal_payload,
                "ref": "3",
                "join_ref": "2",
            }

            print(f"[*] Sending trade order to server...")
            await ws.send(json.dumps(create_frame))

            # Await reply and 'opened' broadcast
            timeout_deadline = time.time() + 8.0
            while time.time() < timeout_deadline:
                try:
                    res_raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
                    res = json.loads(res_raw)
                    if res.get("ref") == "3":
                        payload = res.get("payload", {})
                        if payload.get("status") == "error":
                            raise RuntimeError(f"Order rejected: {payload}")
                    if res.get("event") == "opened":
                        deal_opened = res.get("payload", {})
                        break
                except asyncio.TimeoutError:
                    break

        if not deal_opened:
            raise RuntimeError("Failed to receive deal confirmation from server!")

        deal_id = deal_opened.get("id")
        deal_uuid = deal_opened.get("uuid")
        open_rate = float(deal_opened.get("open_rate", 0.0))
        payout_rate = deal_opened.get("payment_rate", 85)
        potential_payout = deal_opened.get("payment", amount * 1.85)

        print(f"\n[+] DEAL OPENED SUCCESSFULLY!")
        print(f"    Deal ID     : {deal_id}")
        print(f"    UUID        : {deal_uuid}")
        print(f"    Open Price  : {open_rate:.8f}")
        print(f"    Payout Rate : {payout_rate}% (Potential: Rp {potential_payout/100:,.0f})")
        print(f"    Expiry At   : {to_wib(deal_opened.get('close_quote_created_at'))}")

        # 3. Stream live ticks from wss://as.stockity.com/ until expiry
        print("\n[*] Streaming live price ticks until expiration...")
        latest_spot = open_rate

        async def tick_watcher():
            nonlocal latest_spot
            try:
                async with websockets.connect(
                    WS_AS_URL, extra_headers=headers
                ) as tick_ws:
                    await tick_ws.send(
                        json.dumps(
                            {"action": "subscribe", "event_type": "reconnect_request"}
                        )
                    )
                    await tick_ws.send(
                        json.dumps({"action": "subscribe", "rics": [self.pair]})
                    )

                    while True:
                        raw = await tick_ws.recv()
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
                                if a.get("ric") == self.pair:
                                    rate = float(a.get("rate", 0.0))
                                    latest_spot = rate
                                    cur_time = self.get_server_time()
                                    seconds_left = max(0, expire_ts - cur_time)
                                    diff = rate - open_rate

                                    if trend == "call":
                                        is_winning = rate >= open_rate
                                    else:
                                        is_winning = rate <= open_rate

                                    status_str = (
                                        "\033[92mWINNING\033[0m"
                                        if is_winning
                                        else "\033[91mLOSING\033[0m"
                                    )
                                    diff_sign = "+" if diff >= 0 else ""

                                    print(
                                        f"    [{self.pair}] "
                                        f"Left: {seconds_left:2d}s | "
                                        f"Spot: {rate:13.8f} | "
                                        f"Entry: {open_rate:13.8f} ({diff_sign}{diff:.8f}) | "
                                        f"Live: {status_str}"
                                    )
            except asyncio.CancelledError:
                pass
            except Exception:
                pass

        watcher_task = asyncio.create_task(tick_watcher())

        # Wait until expiration arrives
        while True:
            cur_time = self.get_server_time()
            if cur_time >= expire_ts:
                break
            await asyncio.sleep(0.5)

        # Cancel tick watcher
        watcher_task.cancel()
        try:
            await watcher_task
        except asyncio.CancelledError:
            pass

        print(f"\n[*] Expiration reached ({wib_expire}). Awaiting server resolution...")
        await asyncio.sleep(2.0)

        # 4. Fetch final official resolution from server
        final_deal = None
        for attempt in range(8):
            final_deal = self.get_deal_from_history(deal_id, deal_uuid)
            if final_deal and final_deal.get("status") in ["won", "lost", "tie"]:
                break
            await asyncio.sleep(1.5)

        if not final_deal:
            # Fallback calculate from latest spot
            diff = latest_spot - open_rate
            if trend == "call":
                is_win = latest_spot >= open_rate
            else:
                is_win = latest_spot <= open_rate
            final_deal = {
                "id": deal_id,
                "uuid": deal_uuid,
                "status": "won" if is_win else "lost",
                "open_rate": open_rate,
                "close_rate": latest_spot,
                "win": potential_payout if is_win else 0,
                "amount": amount,
                "trend": trend,
            }

        # Format result
        status = final_deal.get("status", "").upper()
        close_rate = final_deal.get("close_rate") or latest_spot
        win_amount = final_deal.get("win", 0)
        net_profit = (win_amount - amount) if status == "WON" else -amount
        bal_info = self.get_balance()
        curr = bal_info.get("currency", "IDR")
        cur_bal = (bal_info.get("amount", 0)) / 100.0

        print("\n" + "=" * 65)
        if status == "WON":
            print(f"\033[92m[★★★ TRADE RESULT: WIN ★★★]\033[0m")
            print(f"    Payout      : Rp {win_amount/100:,.0f} {curr}")
            print(f"    Net Profit  : \033[92m+Rp {net_profit/100:,.0f} {curr}\033[0m")
        elif status == "TIE":
            print(f"\033[93m[=== TRADE RESULT: TIE (DRAW) ===]\033[0m")
            print(f"    Refund      : Rp {amount/100:,.0f} {curr}")
        else:
            print(f"\033[91m[✕✕✕ TRADE RESULT: LOSE ✕✕✕]\033[0m")
            print(f"    Loss        : \033[91m-Rp {amount/100:,.0f} {curr}\033[0m")

        print(f"    Entry Price : {open_rate:.8f}")
        print(f"    Close Price : {close_rate:.8f}")
        print(f"    Difference  : {close_rate - open_rate:+.8f}")
        print(f"    Finished At : {to_wib(final_deal.get('finished_at'))}")
        print(f"    Balance Now : Rp {cur_bal:,.0f} {curr} ({self.account_type.upper()})")
        print("=" * 65 + "\n")

        return {
            "deal_id": deal_id,
            "uuid": deal_uuid,
            "asset": self.pair,
            "trend": trend,
            "account_type": self.account_type,
            "status": status,
            "amount": amount,
            "win": win_amount,
            "net_profit": net_profit,
            "open_rate": open_rate,
            "close_rate": close_rate,
            "open_time_wib": wib_open,
            "expire_time_wib": wib_expire,
            "balance_after": cur_bal,
        }


def main():
    parser = argparse.ArgumentParser(
        description="Execute 1-minute Buy/Sell deal on Stockity and monitor live resolution."
    )
    parser.add_argument(
        "action",
        choices=["call", "put", "buy", "sell", "naik", "turun"],
        help="Trade direction: call/buy/naik OR put/sell/turun",
    )
    parser.add_argument(
        "--amount",
        "-m",
        type=int,
        default=1400000,
        help="Deal amount (default: 1400000 = Rp 14.000)",
    )
    parser.add_argument(
        "--type",
        "-t",
        choices=["demo", "real"],
        default="demo",
        help="Account balance type: demo or real (default: demo)",
    )
    parser.add_argument(
        "--pair",
        "-p",
        default=DEFAULT_PAIR,
        help=f"Asset symbol (default: {DEFAULT_PAIR})",
    )
    parser.add_argument(
        "--auth-file",
        "-a",
        default=DEFAULT_AUTH_FILE,
        help=f"Path to auth.json file (default: {DEFAULT_AUTH_FILE})",
    )
    parser.add_argument(
        "--save-json",
        "-s",
        default="trade_result.json",
        help="File path to save the final trade outcome JSON",
    )

    args = parser.parse_args()

    # If user passed smaller amount e.g. 14000 instead of 1400000
    deal_amt = args.amount
    if deal_amt < 100000:
        deal_amt = deal_amt * 100

    trader = StockityTrader(
        auth_file=args.auth_file,
        pair=args.pair,
        account_type=args.type,
    )

    result = asyncio.run(trader.execute_trade(trend=args.action, amount=deal_amt))

    if args.save_json:
        out_path = os.path.abspath(args.save_json)
        with open(out_path, "w", encoding="utf-8") as f:
            json.dump(result, f, indent=2)
        print(f"[+] Saved trade result to: {out_path}")


if __name__ == "__main__":
    main()

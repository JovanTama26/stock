#!/usr/bin/env python3
"""
Stockity Historical Ticks & Candles Fetcher for Crypto IDX (Z-CRY/IDX)
Retrieves historical high-resolution tick-level (1s) and candle data with automatic pagination and WIB timestamps.
"""

import argparse
import csv
from datetime import datetime, timezone
import json
import os
import sys
import time
from typing import Any, Dict, List, Optional
from urllib.parse import quote
from zoneinfo import ZoneInfo

import httpx

DEFAULT_AUTH_FILE = "auth.json"
DEFAULT_PAIR = "Z-CRY/IDX"
API_BASE_URL = "https://api.stockity.com"
USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/122.0.0.0 Safari/537.36"
)
WIB_TZ = ZoneInfo("Asia/Jakarta")

# Frame mapping table from Stockity engine
TIMEFRAME_CONFIG = {
    "1s": {"frame": 1, "interval": 15, "unit_ms": 60 * 1000},  # 15 min chunks (900 ticks)
    "5s": {"frame": 5, "interval": 1, "unit_ms": 3600 * 1000},  # 1 hour chunks (720 candles)
    "15s": {"frame": 15, "interval": 4, "unit_ms": 3600 * 1000},  # 4 hour chunks (960 candles)
    "30s": {"frame": 30, "interval": 12, "unit_ms": 3600 * 1000},  # 12 hour chunks
    "1m": {"frame": 60, "interval": 24, "unit_ms": 3600 * 1000},  # 24 hour chunks (1440 candles)
    "5m": {"frame": 300, "interval": 4, "unit_ms": 86400 * 1000},  # 4 day chunks
    "15m": {"frame": 900, "interval": 12, "unit_ms": 86400 * 1000},  # 12 day chunks
    "1h": {"frame": 3600, "interval": 48, "unit_ms": 86400 * 1000},  # 48 day chunks
    "1d": {"frame": 86400, "interval": 1152, "unit_ms": 86400 * 1000},
}


def to_wib(raw_ts: Optional[str]) -> str:
    if not raw_ts:
        return ""
    try:
        dt = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
        return dt.astimezone(WIB_TZ).strftime("%Y-%m-%d %H:%M:%S WIB")
    except Exception:
        return str(raw_ts)


class StockityHistoryFetcher:
    def __init__(
        self,
        auth_file: str = DEFAULT_AUTH_FILE,
        pair: str = DEFAULT_PAIR,
        locale: str = "id",
    ):
        self.auth_file = auth_file
        self.pair = pair
        self.locale = locale
        self.authtoken: str = ""
        self.device_id: str = ""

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

        if not self.authtoken:
            raise ValueError("Authtoken not found in auth.json")

    def _get_headers(self) -> Dict[str, str]:
        return {
            "User-Agent": USER_AGENT,
            "Authorization-Token": self.authtoken,
            "Device-Id": self.device_id,
            "Device-Type": "web",
            "Origin": "https://stockity.com",
            "Referer": "https://stockity.com/",
        }

    def fetch_chunk(self, aligned_iso: str, frame: int) -> List[Dict]:
        """Fetch a single aligned chunk of historical ticks/candles."""
        encoded_ric = quote(self.pair, safe="")
        url = f"{API_BASE_URL}/candles/v1/{encoded_ric}/{aligned_iso}/{frame}?locale={self.locale}"
        resp = httpx.get(url, headers=self._get_headers(), timeout=15.0)
        resp.raise_for_status()
        return resp.json().get("data", [])

    def fetch_history(
        self,
        timeframe: str = "1s",
        limit: int = 100,
        end_time_utc: Optional[datetime] = None,
    ) -> List[Dict[str, Any]]:
        """
        Fetch historical candles/ticks paginating backwards until `limit` is fulfilled.
        """
        tf_key = timeframe.lower()
        if tf_key not in TIMEFRAME_CONFIG:
            raise ValueError(
                f"Invalid timeframe '{timeframe}'. Choose from: {list(TIMEFRAME_CONFIG.keys())}"
            )

        conf = TIMEFRAME_CONFIG[tf_key]
        frame = conf["frame"]
        interval = conf["interval"]
        unit_ms = conf["unit_ms"]
        chunk_ms = interval * unit_ms

        end_dt = end_time_utc or datetime.now(timezone.utc)
        current_ms = int(end_dt.timestamp() * 1000)

        collected: List[Dict[str, Any]] = []
        fetched_chunks = set()

        while len(collected) < limit:
            aligned_ms = (current_ms // chunk_ms) * chunk_ms
            aligned_dt = datetime.fromtimestamp(
                aligned_ms / 1000, tz=timezone.utc
            ).strftime("%Y-%m-%dT%H:%M:%S")

            if aligned_dt in fetched_chunks:
                # Step back one full chunk
                current_ms -= chunk_ms
                aligned_ms = (current_ms // chunk_ms) * chunk_ms
                aligned_dt = datetime.fromtimestamp(
                    aligned_ms / 1000, tz=timezone.utc
                ).strftime("%Y-%m-%dT%H:%M:%S")

            fetched_chunks.add(aligned_dt)

            try:
                batch = self.fetch_chunk(aligned_iso=aligned_dt, frame=frame)
            except Exception as e:
                print(f"[!] Error fetching chunk {aligned_dt}: {e}")
                break

            if not batch:
                # If current chunk has no data, try stepping back
                current_ms -= chunk_ms
                if len(fetched_chunks) > 50:
                    break
                continue

            # Process items into structured format
            for item in reversed(batch):
                raw_ts = item.get("created_at")
                open_val = float(item.get("open", 0.0))
                high_val = float(item.get("high", 0.0))
                low_val = float(item.get("low", 0.0))
                close_val = float(item.get("close", 0.0))

                entry = {
                    "ric": self.pair,
                    "timeframe": timeframe,
                    "time_wib": to_wib(raw_ts),
                    "created_at_utc": raw_ts,
                    "open": open_val,
                    "high": high_val,
                    "low": low_val,
                    "close": close_val,
                    "rate": close_val,
                    "diff": close_val - open_val,
                    "trend": (
                        "UP"
                        if close_val > open_val
                        else ("DOWN" if close_val < open_val else "FLAT")
                    ),
                }
                collected.append(entry)
                if len(collected) >= limit:
                    break

            current_ms = aligned_ms - 1000

        # Sort chronologically (oldest to newest)
        collected.reverse()
        return collected


def main():
    parser = argparse.ArgumentParser(
        description="Fetch historical ticks & candles for Crypto IDX (Z-CRY/IDX) from Stockity."
    )
    parser.add_argument(
        "--timeframe",
        "-t",
        default="1s",
        choices=list(TIMEFRAME_CONFIG.keys()),
        help="Candle granularity: 1s (ticks), 5s, 15s, 30s, 1m, 5m, 15m, 1h, 1d (default: 1s)",
    )
    parser.add_argument(
        "--limit",
        "-n",
        type=int,
        default=25,
        help="Number of historical ticks/candles to retrieve (default: 25)",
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
        help=f"Path to auth.json (default: {DEFAULT_AUTH_FILE})",
    )
    parser.add_argument(
        "--save-json",
        "-sj",
        default=None,
        help="Optional path to save data to JSON file",
    )
    parser.add_argument(
        "--save-csv",
        "-sc",
        default=None,
        help="Optional path to save data to CSV file",
    )

    args = parser.parse_args()

    print(
        f"[*] Fetching historical {args.timeframe} data for {args.pair} (limit={args.limit})..."
    )
    fetcher = StockityHistoryFetcher(auth_file=args.auth_file, pair=args.pair)

    start_t = time.time()
    records = fetcher.fetch_history(timeframe=args.timeframe, limit=args.limit)
    elapsed = time.time() - start_t

    if not records:
        print("[!] No records found!")
        sys.exit(1)

    print(f"[+] Retrieved {len(records)} records in {elapsed:.2f}s\n")

    # Display table in terminal
    header = (
        f"{'#':<4s} | {'Time (WIB)':<23s} | {'Open':<14s} | {'High':<14s} | "
        f"{'Low':<14s} | {'Close / Rate':<14s} | {'Trend':<5s}"
    )
    print("=" * len(header))
    print(header)
    print("-" * len(header))

    for idx, r in enumerate(records, 1):
        trend_color = (
            "\033[92mUP  \033[0m"
            if r["trend"] == "UP"
            else ("\033[91mDOWN\033[0m" if r["trend"] == "DOWN" else "FLAT")
        )
        print(
            f"{idx:<4d} | {r['time_wib']:<23s} | {r['open']:<14.8f} | {r['high']:<14.8f} | "
            f"{r['low']:<14.8f} | {r['close']:<14.8f} | {trend_color}"
        )

    print("=" * len(header))

    # Summary
    first_r = records[0]
    last_r = records[-1]
    net_chg = last_r["close"] - first_r["open"]
    pct_chg = (net_chg / first_r["open"]) * 100

    print(f"\n[SUMMARY] Range: {first_r['time_wib']}  --->  {last_r['time_wib']}")
    print(
        f"          Start : {first_r['open']:.8f}  |  End: {last_r['close']:.8f}  |  "
        f"Change: {net_chg:+.8f} ({pct_chg:+.4f}%)"
    )

    if args.save_json:
        out_j = os.path.abspath(args.save_json)
        with open(out_j, "w", encoding="utf-8") as f:
            json.dump(records, f, indent=2)
        print(f"[+] Saved JSON to: {out_j}")

    if args.save_csv:
        out_c = os.path.abspath(args.save_csv)
        keys = list(records[0].keys())
        with open(out_c, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=keys)
            writer.writeheader()
            writer.writerows(records)
        print(f"[+] Saved CSV to: {out_c}")


if __name__ == "__main__":
    main()

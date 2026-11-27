#!/usr/bin/env python3
"""
Stockity Direct API Login & Session Extractor
"""

import argparse
import datetime
import json
import os
import sys
import uuid
from typing import Any, Dict, Optional

import httpx

API_BASE_URL = "https://api.stockity.com"
DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/122.0.0.0 Safari/537.36"
)


class StockityClient:
    def __init__(
        self,
        device_id: Optional[str] = None,
        locale: str = "id",
        timezone: str = "Asia/Jakarta",
        user_agent: str = DEFAULT_USER_AGENT,
        timeout: float = 30.0,
    ):
        self.device_id = device_id or uuid.uuid4().hex
        self.locale = locale
        self.timezone = timezone
        self.user_agent = user_agent
        self.timeout = timeout
        self.authtoken: Optional[str] = None
        self.user_id: Optional[str] = None

        self.client = httpx.Client(
            base_url=API_BASE_URL,
            headers={
                "User-Agent": self.user_agent,
                "Accept": "application/json, text/plain, */*",
                "Accept-Language": "en-US,en;q=0.9,id;q=0.8",
                "Content-Type": "application/json",
                "Origin": "https://stockity.com",
                "Referer": "https://stockity.com/",
                "Device-Id": self.device_id,
                "Device-Type": "web",
                "User-Timezone": self.timezone,
                "Cache-Control": "no-cache, no-store, must-revalidate",
            },
            cookies={
                "device_id": self.device_id,
                "device_type": "web",
                "locale": self.locale,
            },
            timeout=self.timeout,
        )

    def login(self, email: str, password: str) -> Dict[str, Any]:
        """Perform sign in via /passport/v2/sign_in."""
        payload = {
            "email": email,
            "password": password,
        }
        resp = self.client.post(
            f"/passport/v2/sign_in?locale={self.locale}", json=payload
        )

        if resp.status_code != 200:
            try:
                err_body = resp.json()
            except Exception:
                err_body = resp.text
            raise RuntimeError(
                f"Login failed (HTTP {resp.status_code}): {err_body}"
            )

        data = resp.json().get("data", {})
        self.authtoken = data.get("authtoken")
        self.user_id = data.get("user_id")

        if not self.authtoken:
            raise RuntimeError(f"Authtoken missing in response: {resp.text}")

        # Update client headers and cookies with authtoken
        self.client.headers["Authorization-Token"] = self.authtoken
        self.client.cookies.set("authtoken", self.authtoken, domain=".stockity.com")

        return data

    def get_private_config(self) -> Dict[str, Any]:
        """Verify authorization and get platform runtime configuration."""
        resp = self.client.get(f"/platform/private/v3/config?locale={self.locale}")
        resp.raise_for_status()
        return resp.json().get("data", {})

    def get_profile(self) -> Dict[str, Any]:
        """Fetch primary user profile (name, balance, contact info, settings)."""
        resp = self.client.get(
            f"/platform/private/v2/profile?locale={self.locale}"
        )
        resp.raise_for_status()
        return resp.json().get("data", {})

    def get_passport_profile(self) -> Dict[str, Any]:
        """Fetch passport registration and verification data."""
        resp = self.client.get(
            f"/passport/v1/user_profile?locale={self.locale}"
        )
        resp.raise_for_status()
        return resp.json().get("data", {})

    def get_bank_accounts(self) -> list:
        """Fetch demo and real accounts balances."""
        resp = self.client.get(f"/bank/v1/read?locale={self.locale}")
        resp.raise_for_status()
        return resp.json().get("data", [])

    def get_user_status(self) -> Dict[str, Any]:
        """Fetch VIP / tier status info."""
        resp = self.client.get(f"/statuses-system/v1/status?locale={self.locale}")
        resp.raise_for_status()
        return resp.json().get("data", {})

    def get_verification_status(self) -> Dict[str, Any]:
        """Fetch KYC / document verification status."""
        resp = self.client.get(
            f"/user-verification/v1/verification_statuses?locale={self.locale}"
        )
        resp.raise_for_status()
        return resp.json().get("data", {})

    def get_2fa_status(self) -> Dict[str, Any]:
        """Fetch 2FA status."""
        resp = self.client.get(f"/passport/v1/2fa?locale={self.locale}")
        resp.raise_for_status()
        return resp.json().get("data", {})

    def extract_full_session(
        self, email: str, password: str
    ) -> Dict[str, Any]:
        """
        Execute login and extract comprehensive session & account payload.
        """
        login_res = self.login(email=email, password=password)

        config = {}
        profile = {}
        passport_prof = {}
        bank_accounts = []
        user_status = {}
        verification = {}
        two_fa = {}

        try:
            config = self.get_private_config()
        except Exception as e:
            config = {"error": str(e)}

        try:
            profile = self.get_profile()
        except Exception as e:
            profile = {"error": str(e)}

        try:
            passport_prof = self.get_passport_profile()
        except Exception as e:
            passport_prof = {"error": str(e)}

        try:
            bank_accounts = self.get_bank_accounts()
        except Exception as e:
            bank_accounts = [{"error": str(e)}]

        try:
            user_status = self.get_user_status()
        except Exception as e:
            user_status = {"error": str(e)}

        try:
            verification = self.get_verification_status()
        except Exception as e:
            verification = {"error": str(e)}

        try:
            two_fa = self.get_2fa_status()
        except Exception as e:
            two_fa = {"error": str(e)}

        session_dump = {
            "auth": {
                "authtoken": self.authtoken,
                "user_id": self.user_id,
                "device_id": self.device_id,
                "device_type": "web",
                "request_headers": {
                    "Authorization-Token": self.authtoken,
                    "Device-Id": self.device_id,
                    "Device-Type": "web",
                    "User-Timezone": self.timezone,
                    "Origin": "https://stockity.com",
                    "Referer": "https://stockity.com/",
                },
                "cookies": {
                    "authtoken": self.authtoken,
                    "device_id": self.device_id,
                    "device_type": "web",
                    "locale": self.locale,
                },
            },
            "profile": profile,
            "passport_profile": passport_prof,
            "bank_accounts": bank_accounts,
            "user_status": user_status,
            "verification": verification,
            "two_factor_auth": two_fa,
            "platform_info": {
                "authorized": config.get("authorized", False),
                "geo": config.get("geo"),
                "api_url": config.get("api_url", API_BASE_URL),
                "ws_url": f"wss://{config.get('ws', 'ws.stockity.com')}/",
                "as_url": f"wss://{config.get('as', 'as.stockity.com')}/",
                "trading_tools": config.get("trading_tools", []),
            },
            "meta": {
                "email": email,
                "locale": self.locale,
                "extracted_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            },
        }

        return session_dump


def main():
    parser = argparse.ArgumentParser(
        description="Login to Stockity via direct REST API and extract session data."
    )
    parser.add_argument(
        "--email",
        "-e",
        default="panjij0987@gmail.com",
        help="Account email address",
    )
    parser.add_argument(
        "--password",
        "-p",
        default="Kontol@1224",
        help="Account password",
    )
    parser.add_argument(
        "--output",
        "-o",
        default="auth.json",
        help="Output JSON file path (default: auth.json)",
    )
    parser.add_argument(
        "--locale",
        "-l",
        default="id",
        help="Locale code (e.g. id, en)",
    )
    parser.add_argument(
        "--timezone",
        "-t",
        default="Asia/Jakarta",
        help="User timezone string (e.g. Asia/Jakarta)",
    )

    args = parser.parse_args()

    print(f"[*] Initializing Stockity client (locale={args.locale})...")
    client = StockityClient(locale=args.locale, timezone=args.timezone)

    print(f"[*] Logging in as: {args.email} ...")
    try:
        session_data = client.extract_full_session(
            email=args.email, password=args.password
        )
    except Exception as e:
        print(f"[!] Login error: {e}", file=sys.stderr)
        sys.exit(1)

    auth = session_data["auth"]
    profile = session_data.get("profile", {})
    accounts = session_data.get("bank_accounts", [])

    print(f"[+] Login successful!")
    print(f"    - User ID   : {auth.get('user_id')}")
    print(f"    - Authtoken : {auth.get('authtoken')}")
    print(f"    - Name      : {profile.get('first_name')} {profile.get('last_name')}")
    print(f"    - Nickname  : {profile.get('nickname')}")
    print(f"    - Phone     : {profile.get('phone')}")
    print(f"    - Country   : {profile.get('country_name')} ({profile.get('country')})")
    print(f"    - Currency  : {profile.get('currency')}")

    print("    - Balances  :")
    for acc in accounts:
        if isinstance(acc, dict) and "account_type" in acc:
            curr = acc.get("currency", "")
            amt = acc.get("amount", 0)
            # Stockity amounts in micro/cents or standard unit?
            print(f"      * {acc.get('account_type').upper():4s}: {amt} {curr}")

    # Write output JSON
    out_path = os.path.abspath(args.output)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(session_data, f, indent=2, ensure_ascii=False)

    print(f"[+] Session and auth data saved to: {out_path}")


if __name__ == "__main__":
    main()

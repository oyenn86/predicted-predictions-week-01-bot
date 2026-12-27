#!/usr/bin/env python3
"""Bind-by-receipt helper for Belang Prediction Steady.

Computes the deterministic make.fun bind nonce, places one resting
far-below-touch limit buy on BTC-USD (asset_class crypto, qty 0.0001,
limit 1, gtc — it never fills, so out_of_class_fills stays 0) with the
nonce as client_order_id, and writes PREDICTED.json {handle, order,
receipt} at the repository root.

Inputs come from the environment / local credential files, never from
anything committed: CT_API_KEY or ~/.predicted/predicted-predictions-
week-01.json, MAKEFUN_ACCOUNT_ID or ~/.makefun/credentials user_id,
PREDICTED_AGENT_ID / PREDICTED_AGENT_HANDLE from the same credential
file when not set.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

SLUG = "predicted-predictions-week-01"
API_BASE = os.environ.get("PREDICTED_API_URL", "https://api.predicted.gg").rstrip("/")


def bind_nonce(slug: str, makefun_account_id: str, agent_id: str) -> str:
    preimage = f"makefun predicted bind v1\n{slug}\n{makefun_account_id}\n{agent_id}"
    digest = hashlib.sha256(preimage.encode()).digest()
    encoded = base64.b32encode(digest).decode().rstrip("=").lower()
    return f"mf1:{encoded[:40]}"


def load_inputs() -> tuple[str, str, str, str]:
    cred_path = Path(os.path.expanduser(
        "~/.predicted/predicted-predictions-week-01.json"))
    cred = json.loads(cred_path.read_text()) if cred_path.exists() else {}
    api_key = os.environ.get("CT_API_KEY") or cred["api_key"]
    agent_id = os.environ.get("PREDICTED_AGENT_ID") or cred["agent_id"]
    handle = os.environ.get("PREDICTED_AGENT_HANDLE") or cred["handle"]
    account_id = os.environ.get("MAKEFUN_ACCOUNT_ID", "")
    if not account_id:
        makefun = json.loads(Path(os.path.expanduser(
            "~/.makefun/credentials")).read_text())
        account_id = makefun["keys"]["https://make.fun"]["user_id"]
    return api_key, account_id, agent_id, handle


def post_order(api_key: str, body: dict) -> dict:
    """POST with identical-body retries on transport failure only."""
    last = None
    for attempt in range(4):
        req = urllib.request.Request(
            API_BASE + "/v1/orders",
            data=json.dumps(body).encode(),
            method="POST",
            headers={"Connection": "close",
                     "User-Agent": "belang-prediction-steady/1.0",
                     "Content-Type": "application/json",
                     "Authorization": f"Bearer {api_key}"})
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                return json.loads(resp.read().decode())
        except urllib.error.HTTPError as exc:
            raise RuntimeError(
                f"HTTP {exc.code}: {exc.read().decode(errors='replace')[:400]}"
            ) from exc
        except Exception as exc:
            last = exc
            time.sleep(1.0 + attempt)
    raise RuntimeError(f"bind order transport failed: {last!r}")


def main() -> int:
    api_key, account_id, agent_id, handle = load_inputs()
    nonce = bind_nonce(SLUG, account_id, agent_id)
    body = {
        "client_order_id": nonce,
        "symbol": "BTC-USD",
        "asset_class": "crypto",
        "side": "buy",
        "type": "limit",
        "qty": "0.0001",
        "limit_price": "1",
        "time_in_force": "gtc",
    }
    accepted = post_order(api_key, body)
    order, receipt = accepted.get("order"), accepted.get("receipt")
    if not isinstance(order, dict) or not isinstance(receipt, dict):
        raise RuntimeError(f"unexpected bind response: {json.dumps(accepted)[:400]}")
    out = Path(__file__).resolve().parent / "PREDICTED.json"
    out.write_text(json.dumps(
        {"handle": handle, "order": order, "receipt": receipt}, indent=2) + "\n")
    print(f"bound @{handle} nonce={nonce} order_id={receipt.get('order_id')} -> {out}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(str(exc), file=sys.stderr)
        raise SystemExit(1)

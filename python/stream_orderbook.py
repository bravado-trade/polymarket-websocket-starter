#!/usr/bin/env python3
"""Stream live prediction-market order books from Bravado's unified WebSocket.

    wss://partner-api.bravadotrade.com/stream/{venue}/partner
    venue: polymarket | kalshi | predictfun

The upgrade request is signed with HMAC-SHA256 using a Market Data key (scope stream.read):
    X-BRAVADO-API-KEY, X-BRAVADO-TIMESTAMP, X-BRAVADO-SIGNATURE
    payload = timestamp_ms \n "GET" \n canonical_path \n sha256_hex("")

After the socket opens, subscribe in-band:
    {"op": "sub", "streams": ["book:<asset>"]}
    polymarket: <asset> = outcome token id; predictfun: on-chain id; kalshi: market ticker.

Every snapshot and delta carries both complete sides of the book, so each frame replaces the
previous book (never patch it).

Docs: https://docs.bravadotrade.com/api/market-data/venue-order-books

Usage:
    python stream_orderbook.py --venue polymarket --asset <OUTCOME_TOKEN_ID>
    python stream_orderbook.py --venue kalshi --asset KXBTCD-26DEC13-T101999.99 --max-frames 20
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import hmac
import json
import os
import random
import time

import websockets
from websockets.exceptions import ConnectionClosed, InvalidStatus

HOST = "partner-api.bravadotrade.com"
VENUES = ("polymarket", "kalshi", "predictfun")


def credentials() -> tuple[str, str]:
    key = os.environ.get("BRAVADO_STREAM_KEY") or os.environ.get("BRAVADO_API_KEY")
    secret = os.environ.get("BRAVADO_STREAM_SECRET") or os.environ.get("BRAVADO_API_SECRET")
    if not key or not secret:
        raise SystemExit(
            "Set BRAVADO_STREAM_KEY and BRAVADO_STREAM_SECRET to a Market Data key "
            "(stream.read) from https://console.bravadotrade.com/overview"
        )
    return key, secret


def sign_headers(path: str) -> dict[str, str]:
    key, secret = credentials()
    ts = str(time.time_ns() // 1_000_000)
    payload = f"{ts}\nGET\n{path}\n{hashlib.sha256(b'').hexdigest()}"
    sig = hmac.new(secret.encode(), payload.encode(), hashlib.sha256).hexdigest()
    return {"X-BRAVADO-API-KEY": key, "X-BRAVADO-TIMESTAMP": ts, "X-BRAVADO-SIGNATURE": sig}


def show(frame: dict) -> None:
    bids, asks = frame.get("bids") or [], frame.get("asks") or []
    best_bid = bids[0] if bids else None
    best_ask = asks[0] if asks else None
    print(
        f"{frame.get('venue')} {frame.get('asset')} {frame.get('type')} seq={frame.get('seq')} "
        f"bid={best_bid} ask={best_ask} levels={len(bids)}/{len(asks)}"
    )


async def run(venue: str, assets: list[str], max_frames: int | None) -> None:
    path = f"/stream/{venue}/partner"
    url = f"wss://{HOST}{path}"
    seen = 0
    backoff = 1.0
    while True:
        try:
            # Fresh timestamp and signature on every (re)connect.
            async with websockets.connect(url, additional_headers=sign_headers(path)) as ws:
                backoff = 1.0
                await ws.send(json.dumps({"op": "sub", "streams": [f"book:{a}" for a in assets]}))
                async for message in ws:
                    frame = json.loads(message)
                    if frame.get("type") == "error":
                        print(f"error {frame.get('code')}: {frame.get('message')}")
                        continue
                    if frame.get("channel") != "book":
                        continue
                    if frame.get("type") in ("snapshot", "delta"):
                        show(frame)  # both carry complete sides: replace your local book
                        seen += 1
                        if max_frames and seen >= max_frames:
                            return
                    elif frame.get("type") == "status":
                        print(f"status {frame.get('asset')} {frame.get('state')} {frame.get('reason') or ''}")
        except InvalidStatus as err:
            # A rejected credential is an HTTP status on the upgrade, never a frame.
            status = err.response.status_code
            print(f"upgrade rejected with HTTP {status}; check the Market Data key, plan and venue access")
            if status in (401, 403):
                raise SystemExit(1)
        except (ConnectionClosed, OSError) as err:
            print(f"disconnected ({type(err).__name__}); reconnecting in {backoff:.0f}s")
        await asyncio.sleep(backoff + random.random())
        backoff = min(backoff * 2, 30.0)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--venue", choices=VENUES, default=os.environ.get("BRAVADO_VENUE", "polymarket"))
    ap.add_argument("--asset", action="append", dest="assets", help="Asset to subscribe to (repeatable)")
    ap.add_argument("--max-frames", type=int, help="Exit after this many book frames")
    args = ap.parse_args()
    assets = args.assets or ([os.environ["BRAVADO_ASSET_ID"]] if os.environ.get("BRAVADO_ASSET_ID") else [])
    if not assets:
        raise SystemExit("Pass --asset <id> (or set BRAVADO_ASSET_ID)")
    try:
        asyncio.run(run(args.venue, assets, args.max_frames))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()

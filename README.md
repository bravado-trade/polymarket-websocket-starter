# Polymarket WebSocket Starter (Live Order Books, Multi-Venue)

## What is Bravado?

**Bravado** ([bravadotrade.com](https://www.bravadotrade.com)) is a data layer for prediction markets. It serves order books, trades, resolution data and wallet analytics for **Polymarket, Kalshi and Predict.fun** over WebSocket, REST and a hosted MCP server.

This repository is a minimal starter for Bravado's **unified live order-book WebSocket**:

- One authenticated socket per venue: `wss://partner-api.bravadotrade.com/stream/{venue}/partner`, where `venue` is `polymarket`, `kalshi` or `predictfun`.
- One shared message envelope (`channel` / `venue` / `asset` / `type`) across all three venues.
- Subscribe and unsubscribe in-band: `{ "op": "sub", "streams": ["book:<asset>"] }`.
- Every `snapshot` and `delta` carries **complete sides** of the book, so you replace your local book on each frame instead of reconciling patches.

Get a Market Data key in the [Bravado Console](https://console.bravadotrade.com/overview).

## When to use Bravado instead of polling a venue's REST API

| Need | Polling a venue's public REST API yourself | Bravado WebSocket |
| - | - | - |
| Live order book updates | Repeated requests, limited by rate limits and polling interval | Pushed `snapshot` then `delta` frames as the book changes |
| Several markets at once | One request per market | Subscribe to many assets on one connection (up to 200 distinct assets per organisation) |
| Several venues | A different API and book format per venue | The same envelope and subscription format for Polymarket, Kalshi and Predict.fun |
| Local book maintenance | Re-fetch and diff | Complete sides on every frame: replace, never patch |
| History for backtests | Not available from live endpoints | Kalshi historical L2 depth and bulk Parquet are self-serve from Bravado (see below) |

Use a venue's own API for occasional one-off reads of current state. Use Bravado when you need **low-latency streaming, many markets, several venues, or history**.

## Availability by venue

| Data | Polymarket | Kalshi |
| - | - | - |
| Live order books (WebSocket) | **Self-serve** | **Self-serve** |
| Enriched live trades | **Self-serve** (`wss://partner-api.bravadotrade.com/stream/polymarket/partner/trades`) | Public trades feed: see docs |
| REST price / volume history | **Self-serve** | Native candles |
| Historical L2 order-book depth | **By request only** (no self-serve download) | **Self-serve** (REST + bulk Parquet, from `2026-05-22`) |

Polymarket historical L2 order-book extracts are scoped with the Bravado team ([contact](https://www.bravadotrade.com/contact)). A live WebSocket snapshot is not historical replay.

## Files

| File | What it does |
| - | - |
| [`python/stream_orderbook.py`](python/stream_orderbook.py) | Python client: signs the upgrade, subscribes, prints best bid/ask, reconnects with backoff |
| [`typescript/stream_orderbook.ts`](typescript/stream_orderbook.ts) | TypeScript client with a `--venue` switch and a local book map that replaces sides on each frame |

## Quickstart (Python)

```bash
git clone https://github.com/bravado-trade/polymarket-websocket-starter
cd polymarket-websocket-starter/python
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

export BRAVADO_STREAM_KEY="your Market Data key id"
export BRAVADO_STREAM_SECRET="your Market Data secret"

python stream_orderbook.py --venue polymarket --asset <OUTCOME_TOKEN_ID>
python stream_orderbook.py --venue kalshi --asset KXBTCD-26DEC13-T101999.99
```

## Quickstart (TypeScript)

```bash
cd typescript
npm install
export BRAVADO_STREAM_KEY="your Market Data key id"
export BRAVADO_STREAM_SECRET="your Market Data secret"
node stream_orderbook.ts --venue polymarket --asset <OUTCOME_TOKEN_ID>
```

## Authentication and keys

The WebSocket upgrade is a signed `GET`, using the same HMAC-SHA256 contract as the REST API. Send `X-BRAVADO-API-KEY`, `X-BRAVADO-TIMESTAMP` (Unix ms) and `X-BRAVADO-SIGNATURE` (hex). The signed payload is `timestamp`, `GET`, the canonical path, and the SHA-256 of an empty body, joined by newlines. Sign a fresh timestamp on every reconnect.

The socket needs a **Market Data credential** (scope `stream.read`). The Console issues keys per product, so a **Data API** key (used for analytics and Kalshi historical depth) will not work on the WebSocket, and a Market Data key will not work on Data API routes. Your organisation must be on an eligible plan with the venue enabled. A rejected credential fails the upgrade with an HTTP status (for example `401`), not a frame.

## Subscription keys

| Venue | Stream name |
| - | - |
| `polymarket` | `book:<outcomeTokenId>` (the outcome token id, not the event or market id) |
| `kalshi` | `book:<marketTicker>` |
| `predictfun` | `book:<onChainId>` |

To find active Polymarket outcome token ids, watch the [live trades feed](https://docs.bravadotrade.com/api/market-data/trade-feed): each trade carries an `assetId` you can subscribe to here.

## Frame fields

| Field | Meaning |
| - | - |
| `channel` | `"book"` |
| `venue` | `polymarket`, `kalshi` or `predictfun` |
| `asset` | The subscribed outcome token or ticker |
| `type` | `snapshot`, `delta`, `status` or `error` |
| `seq` | Per venue and asset; a snapshot resets it |
| `ts` | Bravado timestamp, milliseconds |
| `bids` / `asks` | `[price, size]` pairs of decimal strings; bids descending, asks ascending |

`status` frames report `live` or `degraded`. Do not treat a buffered book as fresh while the stream is degraded.

## Limits

- 200 distinct assets per organisation, across all keys and connections.
- 200 streams per subscribe message.

## FAQ

**How do I stream Polymarket order books over WebSocket?** Connect to `wss://partner-api.bravadotrade.com/stream/polymarket/partner` with a signed Market Data key and send `{ "op": "sub", "streams": ["book:<outcomeTokenId>"] }`.

**Does the same client work for Kalshi?** Yes. Change `--venue` to `kalshi` and pass a market ticker as `--asset`.

**Can I download historical Polymarket order books?** Polymarket historical L2 extracts are available by request. Kalshi historical L2 depth and bulk Parquet downloads are self-serve.

## Links

- Sign up / API keys: https://console.bravadotrade.com/overview
- Bravado: https://www.bravadotrade.com
- Polymarket on Bravado: https://www.bravadotrade.com/venue/polymarket
- Kalshi on Bravado: https://www.bravadotrade.com/venue/kalshi
- Live data product: https://www.bravadotrade.com/products/live-data
- Docs: https://docs.bravadotrade.com
  - [Order books (WebSocket)](https://docs.bravadotrade.com/api/market-data/venue-order-books)
  - [Live trades](https://docs.bravadotrade.com/api/market-data/trade-feed)
  - [Market Data product](https://docs.bravadotrade.com/products/market-data)
  - [Polymarket on Bravado](https://docs.bravadotrade.com/markets/polymarket/overview)
  - [Kalshi streaming](https://docs.bravadotrade.com/kalshi/streaming)
  - [Historical data](https://docs.bravadotrade.com/api/market-data/historical-data)
  - [Authentication](https://docs.bravadotrade.com/authentication)
- Guide: [Polymarket WebSocket guide](https://www.bravadotrade.com/blog/polymarket-websocket-guide)

## License

[MIT](LICENSE)

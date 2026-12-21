// Stream live prediction-market order books from Bravado's unified WebSocket (Node.js 22+).
//
//   wss://partner-api.bravadotrade.com/stream/{venue}/partner    venue: polymarket | kalshi | predictfun
//
// The upgrade is signed with HMAC-SHA256 using a Market Data key (scope stream.read).
// Subscribe in-band: { "op": "sub", "streams": ["book:<asset>"] }
//   polymarket: outcome token id; predictfun: on-chain id; kalshi: market ticker.
// Snapshots and deltas both carry complete sides: replace your local book on every frame.
//
// Docs: https://docs.bravadotrade.com/api/market-data/venue-order-books
//
// Usage:
//   node stream_orderbook.ts --venue polymarket --asset <OUTCOME_TOKEN_ID>
//   node stream_orderbook.ts --venue kalshi --asset KXBTCD-26DEC13-T101999.99
import { createHash, createHmac } from "node:crypto";
import WebSocket from "ws";

const HOST = "partner-api.bravadotrade.com";
const VENUES = ["polymarket", "kalshi", "predictfun"] as const;
type Venue = (typeof VENUES)[number];

interface BookFrame {
  channel?: string;
  venue?: string;
  asset?: string;
  type?: string;
  seq?: number;
  ts?: number;
  bids?: [string, string][];
  asks?: [string, string][];
  state?: string;
  reason?: string;
  code?: string;
  message?: string;
}

function credentials(): { key: string; secret: string } {
  const key = process.env.BRAVADO_STREAM_KEY ?? process.env.BRAVADO_API_KEY;
  const secret = process.env.BRAVADO_STREAM_SECRET ?? process.env.BRAVADO_API_SECRET;
  if (!key || !secret) {
    throw new Error(
      "Set BRAVADO_STREAM_KEY and BRAVADO_STREAM_SECRET to a Market Data key (stream.read) from https://console.bravadotrade.com/overview",
    );
  }
  return { key, secret };
}

function signHeaders(path: string): Record<string, string> {
  const { key, secret } = credentials();
  const ts = String(Date.now());
  const payload = [ts, "GET", path, createHash("sha256").update("").digest("hex")].join("\n");
  return {
    "X-BRAVADO-API-KEY": key,
    "X-BRAVADO-TIMESTAMP": ts,
    "X-BRAVADO-SIGNATURE": createHmac("sha256", secret).update(payload).digest("hex"),
  };
}

function parseArgs(argv: string[]): { venue: Venue; assets: string[] } {
  let venue = (process.env.BRAVADO_VENUE ?? "polymarket") as Venue;
  const assets: string[] = [];
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === "--venue") venue = argv[++i] as Venue;
    else if (argv[i] === "--asset") assets.push(argv[++i]);
  }
  if (!assets.length && process.env.BRAVADO_ASSET_ID) assets.push(process.env.BRAVADO_ASSET_ID);
  if (!VENUES.includes(venue)) throw new Error(`--venue must be one of ${VENUES.join(", ")}`);
  if (!assets.length) throw new Error("Pass --asset <id> (or set BRAVADO_ASSET_ID)");
  return { venue, assets };
}

// Local books keyed by asset. Each frame replaces both sides.
const books = new Map<string, { bids: [string, string][]; asks: [string, string][] }>();
let backoffMs = 1000;
let stopped = false;
let reconnectTimer: NodeJS.Timeout | undefined;

function connect(venue: Venue, assets: string[]): void {
  const path = `/stream/${venue}/partner`;
  const ws = new WebSocket(`wss://${HOST}${path}`, { headers: signHeaders(path) }); // fresh signature each connect

  ws.on("open", () => {
    backoffMs = 1000;
    ws.send(JSON.stringify({ op: "sub", streams: assets.map((a) => `book:${a}`) }));
    console.log(`connected to ${venue}; subscribed to ${assets.join(", ")}`);
  });

  ws.on("message", (data) => {
    const frame = JSON.parse(data.toString()) as BookFrame;
    if (frame.type === "error") return console.error(`error ${frame.code}: ${frame.message ?? ""}`);
    if (frame.channel !== "book" || !frame.asset) return;
    if (frame.type === "snapshot" || frame.type === "delta") {
      books.set(frame.asset, { bids: frame.bids ?? [], asks: frame.asks ?? [] });
      const b = books.get(frame.asset)!;
      console.log(
        `${frame.venue} ${frame.asset} ${frame.type} seq=${frame.seq} ` +
          `bid=${JSON.stringify(b.bids[0] ?? null)} ask=${JSON.stringify(b.asks[0] ?? null)} ` +
          `levels=${b.bids.length}/${b.asks.length}`,
      );
    } else if (frame.type === "status") {
      console.log(`status ${frame.asset} ${frame.state} ${frame.reason ?? ""}`);
    }
  });

  ws.on("unexpected-response", (_req, res) => {
    // A rejected credential ends the upgrade as an HTTP status, never as a frame.
    console.error(`upgrade rejected with HTTP ${res.statusCode}; check the Market Data key, plan and venue access`);
    if (res.statusCode === 401 || res.statusCode === 403) stopped = true;
    res.resume();
    scheduleReconnect(venue, assets);
  });

  ws.on("error", (err) => console.error(`socket error: ${err.message}`));
  ws.on("close", () => scheduleReconnect(venue, assets));
}

function scheduleReconnect(venue: Venue, assets: string[]): void {
  if (stopped || reconnectTimer) return;
  const wait = backoffMs + Math.random() * 1000;
  backoffMs = Math.min(backoffMs * 2, 30000);
  console.log(`reconnecting in ${(wait / 1000).toFixed(1)}s`);
  reconnectTimer = setTimeout(() => {
    reconnectTimer = undefined;
    connect(venue, assets);
  }, wait);
}

try {
  const { venue, assets } = parseArgs(process.argv.slice(2));
  credentials();
  connect(venue, assets);
} catch (err) {
  console.error((err as Error).message);
  process.exit(1);
}

// download.mjs (ریپو funda-radar-candle-data)
import { readFileSync, writeFileSync, mkdirSync } from "node:fs";
import { gzipSync } from "node:zlib";
import { createHash } from "node:crypto";

const DAY = 86400000;
const TF = { "5m": [300000, 90], "15m": [900000, 150], "1h": [3600000, 365], "4h": [14400000, 700], "1d": [86400000, 2000] };
const EXTRA = 100, MIN_VOL = 500000;
const hash = (s) => parseInt(createHash("sha1").update(s).digest("hex").slice(0, 8), 16);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function get(url) {
  for (let i = 0; ; i++) {
    const res = await fetch(url, { signal: AbortSignal.timeout(20000) }).catch(() => null);
    if (res && res.ok) return res.json();
    const retry = !res || res.status === 429 || res.status >= 500;
    if (!retry || i >= 4) throw new Error(`HTTP ${res ? res.status : "network"}`);
    await sleep(1500 * (i + 1));
  }
}
const row = (t, o, h, l, c, v) => [+t, +o, +h, +l, +c, +v];

async function bybit(sym, tf, from, to) {
  const iv = { "5m": "5", "15m": "15", "1h": "60", "4h": "240", "1d": "D" }[tf];
  const out = [];
  for (let g = 0, end = to; g < 60 && end > from; g++) {
    const j = await get(`https://api.bybit.com/v5/market/kline?category=spot&symbol=${encodeURIComponent(sym)}USDT&interval=${iv}&start=${from}&end=${end}&limit=1000`);
    const list = (j.retCode === 0 && j.result && j.result.list) || [];
    if (!list.length) break;
    for (const r of list) out.push(row(r[0], r[1], r[2], r[3], r[4], r[5]));
    const oldest = +list[list.length - 1][0];
    if (oldest >= end) break;
    end = oldest - 1;
  }
  return out;
}

async function kucoin(sym, tf, from, to) {
  const iv = { "5m": "5min", "15m": "15min", "1h": "1hour", "4h": "4hour", "1d": "1day" }[tf];
  const out = [], start = Math.floor(from / 1000);
  for (let g = 0, end = Math.floor(to / 1000); g < 60 && end > start; g++) {
    const j = await get(`https://api.kucoin.com/api/v1/market/candles?type=${iv}&symbol=${encodeURIComponent(sym)}-USDT&startAt=${start}&endAt=${end}`);
    const list = (j.code === "200000" && j.data) || [];
    if (!list.length) break;
    for (const r of list) out.push(row(r[0] * 1000, r[1], r[3], r[4], r[2], r[5]));
    const oldest = +list[list.length - 1][0];
    if (oldest >= end) break;
    end = oldest - 1;
    await sleep(120);
  }
  return out;
}

async function mexc(sym, tf, from, to) {
  const iv = { "5m": "5m", "15m": "15m", "1h": "60m", "4h": "4h", "1d": "1d" }[tf];
  const step = TF[tf][0], out = [];
  for (let g = 0, start = from; g < 120 && start < to; g++, start += step * 500) {
    const end = Math.min(to, start + step * 500 - 1);
    const list = await get(`https://api.mexc.com/api/v3/klines?symbol=${encodeURIComponent(sym)}USDT&interval=${iv}&startTime=${start}&endTime=${end}&limit=500`);
    if (Array.isArray(list)) for (const r of list) out.push(row(r[0], r[1], r[2], r[3], r[4], r[5]));
  }
  return out;
}

const SOURCES = { bybit, kucoin, mexc };

async function candles(sym, tf, now) {
  const [step, days] = TF[tf];
  const to = Math.floor(now / step) * step - 1;
  const from = Math.floor((now - days * DAY) / step) * step;
  let best = { src: null, rows: [] };
  for (const [src, fn] of Object.entries(SOURCES)) {
    try {
      const all = await fn(sym, tf, from, to);
      const rows = [...new Map(all.filter((r) => r[0] >= from && r[0] <= to && r.every(Number.isFinite)).map((r) => [r[0], r])).values()].sort((a, b) => a[0] - b[0]);
      if (rows.length > best.rows.length) best = { src, rows };
      if (rows.length >= ((to - from) / step) * 0.95) break;
    } catch { /* منبع بعدی */ }
  }
  return best;
}

async function plan() {
  const listed = readFileSync("symbols.txt", "utf8").split("\n").filter((l) => !l.startsWith("#")).join(" ").split(/\s+/).filter(Boolean);
  const have = new Set([...listed, "BTC", "ETH"]);
  let extra = [];
  try {
    const j = await get("https://api.kucoin.com/api/v1/market/allTickers");
    extra = j.data.ticker
      .filter((t) => t.symbol.endsWith("-USDT") && +t.volValue >= MIN_VOL)
      .map((t) => t.symbol.slice(0, -5))
      .filter((s) => !have.has(s) && !/(3L|3S|UP|DOWN)$|^(USDC|USDD|DAI|TUSD|FDUSD)$/.test(s))
      .sort((a, b) => hash(a) - hash(b))
      .slice(0, EXTRA);
  } catch (e) {
    console.log("extra list failed:", e.message);
  }
  const universe = [...have, ...extra].map((s) => ({ s, group: extra.includes(s) ? "extra" : "explosive", holdout: s !== "BTC" && s !== "ETH" && hash(s) % 4 === 0 }));
  writeFileSync("universe.json", JSON.stringify({ now: Date.now(), holdout_from: "2026-12-03", coins: universe }, null, 1));
  console.log(`coins: ${universe.length} | extra: ${extra.length}`);
}

async function run(shard, shards) {
  const { now, coins } = JSON.parse(readFileSync("universe.json", "utf8"));
  const report = [];
  for (const { s } of coins.filter((_, i) => i % shards === shard)) {
    const line = { s };
    for (const tf of Object.keys(TF)) {
      const { src, rows } = await candles(s, tf, now);
      line[tf] = { src, n: rows.length };
      if (!rows.length) continue;
      mkdirSync(`data/${tf}`, { recursive: true });
      const csv = "t,o,h,l,c,v\n" + rows.map((r) => [r[0] / 1000, ...r.slice(1)].join(",")).join("\n");
      writeFileSync(`data/${tf}/${s}.csv.gz`, gzipSync(csv, { level: 9 }));
    }
    report.push(line);
    console.log(JSON.stringify(line));
  }
  mkdirSync("data/report", { recursive: true });
  writeFileSync(`data/report/shard-${shard}.json`, JSON.stringify(report));
}

const [mode, shard, shards] = process.argv.slice(2);
if (mode === "plan") await plan();
else await run(Number(shard), Number(shards));

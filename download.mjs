// download.mjs (ریپو funda-radar-candle-data)
import { readFileSync, writeFileSync, mkdirSync } from "node:fs";
import { gzipSync } from "node:zlib";
import { createHash } from "node:crypto";

const DAY = 86400000;
const TF = { "5m": [300000, 90], "15m": [900000, 150], "1h": [3600000, 365], "4h": [14400000, 700], "1d": [86400000, 2000] };
const EXTRA = 250, MIN_VOL = 100000;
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

// download.mjs (ریپو funda-radar-candle-data)
// صفحه‌بندی از جدید به قدیم؛ اگر تاریخچه‌ی قدیمی‌تر خطا داد، همان مقدار گرفته‌شده می‌ماند
async function pages(tf, from, to, size, one, pause = 0) {
  const step = TF[tf][0], out = [];
  for (let g = 0, end = to; g < 80 && end > from; g++) {
    const start = Math.max(from, end + 1 - step * size);
    let list;
    try { list = await one(start, end); } catch (e) { if (out.length) break; throw e; }
    if (!list.length) break;
    out.push(...list);
    end = start - 1;
    if (pause) await sleep(pause);
  }
  return out;
}
const sec = (ms) => Math.floor(ms / 1000);
const arr = (x) => { if (!Array.isArray(x)) throw new Error(String(x?.label || x?.msg || x?.mc || x?.["err-msg"] || x?.error_code || "bad").slice(0, 60)); return x; };
const names = (a, b, c, d, e) => ({ "5m": a, "15m": b, "1h": c, "4h": d, "1d": e });
const STD = names("5m", "15m", "1h", "4h", "1d");
const enc = encodeURIComponent;

const SOURCES = {
  mexc: (s, tf, from, to) => pages(tf, from, to, 500, async (a, b) =>
    arr(await get(`https://api.mexc.com/api/v3/klines?symbol=${enc(s)}USDT&interval=${tf === "1h" ? "60m" : tf}&startTime=${a}&endTime=${b}&limit=500`))
      .map((r) => row(r[0], r[1], r[2], r[3], r[4], r[5]))),

  kucoin: (s, tf, from, to) => pages(tf, from, to, 1500, async (a, b) => {
    const j = await get(`https://api.kucoin.com/api/v1/market/candles?type=${names("5min", "15min", "1hour", "4hour", "1day")[tf]}&symbol=${enc(s)}-USDT&startAt=${sec(a)}&endAt=${sec(b)}`);
    return arr(j.code === "200000" ? j.data : j).map((r) => row(r[0] * 1000, r[1], r[3], r[4], r[2], r[5]));
  }, 120),

  // Gate فقط ۱۰ هزار کندل آخر را می‌دهد
  gate: (s, tf, from, to) => pages(tf, Math.max(from, to - TF[tf][0] * 9900), to, 900, async (a, b) =>
    arr(await get(`https://api.gateio.ws/api/v4/spot/candlesticks?currency_pair=${enc(s)}_USDT&interval=${STD[tf]}&from=${sec(a)}&to=${sec(b)}`))
      .map((r) => row(r[0] * 1000, r[5], r[3], r[4], r[2], r[6])), 100),

  // HTX فقط ۲۰۰۰ کندل آخر، بدون صفحه‌بندی
  htx: async (s, tf) => {
    const j = await get(`https://api.huobi.pro/market/history/kline?symbol=${enc(s.toLowerCase())}usdt&period=${names("5min", "15min", "60min", "4hour", "1day")[tf]}&size=2000`);
    return arr(j.status === "ok" ? j.data : j).map((r) => row(r.id * 1000, r.open, r.high, r.low, r.close, r.amount));
  },

  xt: (s, tf, from, to) => pages(tf, from, to, 900, async (a, b) => {
    const j = await get(`https://sapi.xt.com/v4/public/kline?symbol=${enc(s.toLowerCase())}_usdt&interval=${STD[tf]}&startTime=${a}&endTime=${b}&limit=1000`);
    return arr(j.rc === 0 ? j.result : j).map((r) => row(r.t, r.o, r.h, r.l, r.c, r.q));
  }, 100),

  lbank: (s, tf, from, to) => pages(tf, from, to, 1900, async (a) => {
    const j = await get(`https://api.lbank.info/v2/kline.do?symbol=${enc(s.toLowerCase())}_usdt&size=2000&type=${names("minute5", "minute15", "hour1", "hour4", "day1")[tf]}&time=${sec(a)}`);
    return arr(j.data).map((r) => row(r[0] * 1000, r[1], r[2], r[3], r[4], r[5]));
  }, 100),

  toobit: (s, tf, from, to) => pages(tf, from, to, 900, async (a, b) =>
    arr(await get(`https://api.toobit.com/quote/v1/klines?symbol=${enc(s)}USDT&interval=${STD[tf]}&startTime=${a}&endTime=${b}&limit=1000`))
      .map((r) => row(r[0], r[1], r[2], r[3], r[4], r[5]))),
};

const clean = (all, from, to) => [...new Map(all.filter((r) => r[0] >= from && r[0] <= to && r.every(Number.isFinite)).map((r) => [r[0], r])).values()].sort((a, b) => a[0] - b[0]);

// حجم دلاری ۷ روز آخر هر صرافی؛ صرافی‌های خیلی کم‌حجم کنار می‌روند
async function probe(sym, now) {
  const to = Math.floor(now / 3600000) * 3600000 - 1, from = to + 1 - 7 * DAY;
  const found = await Promise.all(Object.entries(SOURCES).map(async ([src, fn]) => {
    try {
      const rows = clean(await fn(sym, "1h", from, to), from, to);
      return { src, usd: Math.round(rows.reduce((a, r) => a + r[4] * r[5], 0)), n: rows.length };
    } catch (e) {
      return { src, usd: 0, n: 0, err: e.message };
    }
  }));
  const best = Math.max(...found.map((x) => x.usd));
  const use = found.filter((x) => x.n && x.usd >= best * 0.2).sort((a, b) => b.usd - a.usd).map((x) => x.src);
  return { use, found };
}

async function candles(sym, tf, now, use) {
  const [step, days] = TF[tf];
  const to = Math.floor(now / step) * step - 1;
  const from = Math.floor((now - days * DAY) / step) * step;
  let best = { src: null, rows: [] };
  for (const src of use) {
    try {
      const rows = clean(await SOURCES[src](sym, tf, from, to), from, to);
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
    const j = await get("https://api.gateio.ws/api/v4/spot/tickers");
    extra = j
      .filter((t) => t.currency_pair.endsWith("_USDT") && +t.quote_volume >= MIN_VOL)
      .map((t) => t.currency_pair.slice(0, -5))
      .filter((s) => !have.has(s) && !/\d[LS]$|^(USDC|USDD|DAI|TUSD|FDUSD|USDE|USD1)$/.test(s))
      .sort((a, b) => hash(a) - hash(b))
      .slice(0, EXTRA);
  } catch (e) {
    console.log("extra list failed:", e.message);
  }
  const universe = [...have, ...extra].map((s) => ({ s, group: extra.includes(s) ? "extra" : "explosive", holdout: s !== "BTC" && s !== "ETH" && hash(s) % 4 === 0 }));
  writeFileSync("universe.json", JSON.stringify({ now: Date.now(), holdout_from: "2026-12-03", coins: universe }, null, 1));
  console.log(`coins: ${universe.length} | extra: ${extra.length}`);
}

// download.mjs (ریپو funda-radar-candle-data)
async function run(shard, shards) {
  const { now, coins } = JSON.parse(readFileSync("universe.json", "utf8"));
  const report = [];
  for (const { s } of coins.filter((_, i) => i % shards === shard)) {
    const { use, found } = await probe(s, now);
    const line = { s, venues: found };
    for (const tf of Object.keys(TF)) {
      const { src, rows } = await candles(s, tf, now, use);
      line[tf] = { src, n: rows.length };
      if (!rows.length) continue;
      mkdirSync(`data/${tf}`, { recursive: true });
      const csv = "t,o,h,l,c,v\n" + rows.map((r) => [r[0] / 1000, ...r.slice(1)].join(",")).join("\n");
      writeFileSync(`data/${tf}/${s}.csv.gz`, gzipSync(csv, { level: 9 }));
    }
    report.push(line);
    console.log(s, use.join(",") || "NONE", line["5m"].src, line["5m"].n);
  }
  mkdirSync("data/report", { recursive: true });
  writeFileSync(`data/report/shard-${shard}.json`, JSON.stringify(report));
}

const [mode, shard, shards] = process.argv.slice(2);
if (mode === "plan") await plan();
else await run(Number(shard), Number(shards));

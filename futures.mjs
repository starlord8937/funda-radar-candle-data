// futures.mjs (ریپو starlord8937/funda-radar-candle-data)
import { readFileSync, writeFileSync, mkdirSync } from "node:fs";
import { gzipSync, inflateRawSync } from "node:zlib";

const BASE = "https://data.binance.vision/data/futures/um";
const DAYS = 700, PARALLEL = 20, H4 = 14400;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
let failed = 0;

function unzip(b) {
  let e = b.length - 22;
  while (e >= 0 && b.readUInt32LE(e) !== 0x06054b50) e--;
  const c = b.readUInt32LE(e + 16), method = b.readUInt16LE(c + 10), size = b.readUInt32LE(c + 20), l = b.readUInt32LE(c + 42);
  const start = l + 30 + b.readUInt16LE(l + 26) + b.readUInt16LE(l + 28);
  const data = b.subarray(start, start + size);
  return (method === 8 ? inflateRawSync(data) : data).toString();
}

async function get(path) {
  for (let i = 0; i < 5; i++) {
    try {
      const res = await fetch(`${BASE}/${path}`, { signal: AbortSignal.timeout(30000) });
      if (res.status === 404) return null;
      if (res.ok) return unzip(Buffer.from(await res.arrayBuffer()));
    } catch { /* تلاش دوباره */ }
    await sleep(1500 * (i + 1));
  }
  failed++;
  return null;
}

// سطرها با نام ستون؛ سطرِ عنوان همیشه اول فایل است
function parse(text) {
  if (!text) return [];
  const [head, ...rows] = text.trim().split(/\r?\n/).map((l) => l.replaceAll('"', "").split(","));
  return rows.map((r) => Object.fromEntries(head.map((h, i) => [h, r[i]])));
}
const secs = (x) => Math.floor((/^\d+$/.test(x) ? +x : Date.parse(x.replace(" ", "T") + "Z")) / 1000);

async function pool(items, fn) {
  const out = [];
  let i = 0;
  await Promise.all(Array.from({ length: PARALLEL }, async () => {
    while (i < items.length) { const n = i++; out[n] = await fn(items[n]); }
  }));
  return out;
}

const ago = (d) => new Date(Date.now() - d * 86400000).toISOString().slice(0, 10);
const metrics = (p, day) => get(`daily/metrics/${p}/${p}-metrics-${day}.zip`);

async function findPair(s) {
  for (const p of [`${s}USDT`, `1000${s}USDT`, `1000000${s}USDT`]) if (await metrics(p, ago(3))) return p;
  return null;
}

function save(dir, s, head, rows) {
  if (!rows.length) return;
  mkdirSync(`futures/${dir}`, { recursive: true });
  writeFileSync(`futures/${dir}/${s}.csv.gz`, gzipSync(head + "\n" + rows.map((r) => r.join(",")).join("\n"), { level: 9 }));
}

async function coin(s) {
  const p = await findPair(s);
  if (!p) return console.log(s, "NO FUTURES");

  const days = Array.from({ length: DAYS }, (_, i) => ago(DAYS - i));
  const raw = (await pool(days, async (d) => parse(await metrics(p, d)))).flat()
    .map((r) => ({ ...r, t: secs(r.create_time) }))
    .sort((a, b) => a.t - b.t);

  // تجمیع ۴ ساعته: t = زمان باز شدن کندل؛ OI و نسبت‌ها آخرین مقدار، نسبت تیکر میانگین
  const bars = new Map();
  for (const r of raw) {
    const t = r.t - (r.t % H4);
    const b = bars.get(t) || { sum: 0, n: 0 };
    b.last = r;
    const x = parseFloat(r.sum_taker_long_short_vol_ratio);
    if (Number.isFinite(x)) { b.sum += x; b.n++; }
    bars.set(t, b);
  }
  save("oi4h", s, "t,oi,oi_value,top_accounts,top_positions,accounts,taker", [...bars].map(([t, { last: r, sum, n }]) => [
    t, r.sum_open_interest, r.sum_open_interest_value, r.count_toptrader_long_short_ratio,
    r.sum_toptrader_long_short_ratio, r.count_long_short_ratio, n ? (sum / n).toFixed(4) : "",
  ]));

  const months = [...new Set(days.map((d) => d.slice(0, 7)))];
  const fund = (await pool(months, async (m) => parse(await get(`monthly/fundingRate/${p}/${p}-fundingRate-${m}.zip`)))).flat()
    .map((r) => [secs(r.calc_time), r.last_funding_rate])
    .sort((a, b) => a[0] - b[0]);
  save("funding", s, "t,rate", fund);
  console.log(s, p, "oi:", bars.size, "funding:", fund.length);
}

const [shard, shards] = process.argv.slice(2).map(Number);
const { coins } = JSON.parse(readFileSync("universe.json", "utf8"));
for (const { s } of coins.filter((_, i) => i % shards === shard)) await coin(s);
console.log("failed requests:", failed);

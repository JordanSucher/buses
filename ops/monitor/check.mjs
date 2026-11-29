// External health check for the bus tracker, run by .github/workflows/monitor.yml.
// Exits non-zero when anything is wrong; GitHub then emails the repo owner about
// the failed run. No dependencies: needs Node 22+ (global fetch and WebSocket).
//
//   node ops/monitor/check.mjs            # check the live site
//   SITE=example.com node ops/monitor/check.mjs
import tls from "node:tls";
import fs from "node:fs";

const SITE = process.env.SITE || "buses.jordansucher.com";
const CERT_MIN_DAYS = 14;
const HEALTH_MAX_AGE_S = 10 * 60;   // server timer writes every 2 min
const MIN_BUSES = 500;
const MAX_FIX_AGE_S = 5 * 60;       // newest bus position must be this fresh

const results = [];
async function check(name, fn) {
  try {
    const { ok, detail } = await fn();
    results.push({ name, ok, detail });
  } catch (e) {
    results.push({ name, ok: false, detail: `error: ${e.message}` });
  }
}

const withTimeout = (p, ms, what) =>
  Promise.race([p, new Promise((_, rej) => setTimeout(() => rej(new Error(`${what} timed out after ${ms / 1000}s`)), ms))]);

await check("Site responds", async () => {
  const r = await withTimeout(fetch(`https://${SITE}/`), 20000, "page");
  return { ok: r.ok, detail: `HTTP ${r.status}` };
});

await check("TLS certificate", () => withTimeout(new Promise((resolve, reject) => {
  const s = tls.connect({ host: SITE, port: 443, servername: SITE }, () => {
    const cert = s.getPeerCertificate();
    const days = Math.floor((new Date(cert.valid_to) - Date.now()) / 86400000);
    const trusted = s.authorized;
    s.end();
    resolve({ ok: trusted && days >= CERT_MIN_DAYS,
              detail: `${trusted ? "trusted" : "NOT trusted: " + s.authorizationError}, expires in ${days} days` });
  });
  s.on("error", reject);
}), 20000, "TLS"));

await check("Server health (/health.json)", async () => {
  const r = await withTimeout(fetch(`https://${SITE}/health.json`, { cache: "no-store" }), 20000, "health.json");
  if (!r.ok) return { ok: false, detail: `HTTP ${r.status}` };
  const h = await r.json();
  const age = Math.round((Date.now() - Date.parse(h.generated_at)) / 1000);
  const failing = Object.entries(h.checks).filter(([, c]) => !c.ok).map(([n, c]) => `${n}: ${c.detail}`);
  const stale = age > HEALTH_MAX_AGE_S;
  const parts = [];
  if (stale) parts.push(`stale: written ${age}s ago (server timer stopped?)`);
  if (failing.length) parts.push("failing: " + failing.join("; "));
  if (!parts.length) parts.push(`all ${Object.keys(h.checks).length} server checks ok (${age}s old)`);
  return { ok: !stale && h.ok, detail: parts.join(" | ") };
});

await check("Live bus feed (/ws)", () => withTimeout(new Promise((resolve, reject) => {
  const ws = new WebSocket(`wss://${SITE}/ws`);
  ws.onmessage = (e) => {
    const m = JSON.parse(e.data);
    if (m.type !== "snapshot") return;
    const newest = Math.max(...m.buses.map((b) => b.ts));
    const age = Math.round(m.server_time - newest);
    ws.close();
    resolve({ ok: m.buses.length >= MIN_BUSES && age <= MAX_FIX_AGE_S,
              detail: `${m.buses.length} buses, newest position ${age}s old` });
  };
  ws.onerror = () => reject(new Error("WebSocket connection failed"));
}), 20000, "WebSocket snapshot"));

// Report
const lines = results.map((r) => `${r.ok ? "✅" : "❌"} **${r.name}**: ${r.detail}`);
const allOk = results.every((r) => r.ok);
const summary = `## Bus tracker: ${allOk ? "healthy" : "PROBLEM"}\n\n${lines.join("\n\n")}\n`;
console.log(summary);
if (process.env.GITHUB_STEP_SUMMARY) fs.appendFileSync(process.env.GITHUB_STEP_SUMMARY, summary);
process.exit(allOk ? 0 : 1);

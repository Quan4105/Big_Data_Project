// P4-T5 / P5-T9: real-browser run of the web UI against the live stream (headless Microsoft Edge via playwright-core).
// Prerequisites: API on :8000 (lake keyspace), streaming service running, `npm run dev` on :5173.
//   node scripts/ui-latency-screenshot.mjs [--out ../evidence/screenshots] [--persona 251924925]
// Selects the persona, screenshots the shelf, clicks "Explore smartphones" (view, view, cart through POST /events),
// waits until the page shows "updated in X.Y s" (or the 15 s give-up message) and screenshots again.
import { chromium } from 'playwright-core';
import fs from 'node:fs';
import path from 'node:path';

const arg = (name, fallback) => {
  const i = process.argv.indexOf(`--${name}`);
  return i > -1 ? process.argv[i + 1] : fallback;
};
const outDir = arg('out', '../evidence/screenshots');
const persona = arg('persona', '251924925');
const url = arg('url', 'http://localhost:5173');
const edge = arg('browser', 'C:\\Program Files (x86)\\Microsoft\\Edge\\Application\\msedge.exe');

fs.mkdirSync(outDir, { recursive: true });
const browser = await chromium.launch({ executablePath: edge, headless: true });
const page = await browser.newPage({ viewport: { width: 1280, height: 1700 } });
const consoleLines = [];
page.on('console', (msg) => consoleLines.push(msg.text()));

await page.goto(url, { waitUntil: 'networkidle' });
await page.selectOption('#user-select', persona);
await page.waitForSelector('.recommendation-card', { timeout: 30000 });
const session = (await page.textContent('.session-id'))?.trim();
const rankBefore = await page.$$eval('.recommendation-card h3', (els) => els.slice(0, 3).map((e) => e.textContent));
const routeBefore = (await page.textContent('.panel-heading .status-pill').catch(() => ''))?.trim();
await page.screenshot({ path: path.join(outDir, 'p4-ui-latency-before.png'), fullPage: true });

const t0 = Date.now();
await page.getByRole('button', { name: /Explore smartphones/ }).click();
await page.waitForFunction(
  () => ['updated', 'timeout'].includes(document.querySelector('[data-latency]')?.getAttribute('data-latency')),
  null, { timeout: 60000 },
).catch(() => {});
await page.waitForTimeout(800); // let the GSAP transitions settle
const phase = await page.getAttribute('[data-latency]', 'data-latency');
const message = (await page.textContent('[data-latency]'))?.trim();
const rankAfter = await page.$$eval('.recommendation-card h3', (els) => els.slice(0, 3).map((e) => e.textContent));
const badges = await page.$$eval('.recommendation-card .reason-tag', (els) => els.slice(0, 5).map((e) => e.textContent));
const shares = await page.$$eval('.share-row', (els) => els.map((e) => e.textContent.replace(/\s+/g, ' ')));
const routeAfter = (await page.textContent('.panel-heading .status-pill').catch(() => ''))?.trim();
await page.screenshot({ path: path.join(outDir, 'p4-ui-latency.png'), fullPage: true });
const result = {
  recorded_at: new Date().toISOString(), browser: await browser.version(), url, persona, session,
  latency_phase: phase, latency_message: message, wall_ms_click_to_final_state: Date.now() - t0,
  route_before: routeBefore, route_after: routeAfter, top3_before: rankBefore, top3_after: rankAfter,
  reason_badges_after: badges, intent_shares: shares, console_latency_lines: consoleLines.filter((l) => l.includes('[latency]')),
};
fs.writeFileSync(path.join(outDir, 'p4-ui-latency.json'), JSON.stringify(result, null, 2) + '\n');
console.log(JSON.stringify(result, null, 2));
await browser.close();
process.exit(phase === 'updated' ? 0 : 1);

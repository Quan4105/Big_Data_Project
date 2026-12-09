// P12 (DEMO.md): the demo as a real browser run (headless Microsoft Edge via playwright-core), step by step, with screenshots and measured values.
// Prerequisites (see docs/report/DEMO.md): Compose stack up, streaming service running on the lake keyspace, API container `p12-api` on :8000
// (lake keyspace, producing to Kafka), `npm run dev` on :5173.
//   node scripts/demo-run.mjs [--out ../evidence/screenshots] [--persona 251924925] [--persona2 394300322]
// Steps: 1 persona shelf, 2 click -> shelf change, 3 fallback route (anonymous), 4 R5 API killed, 5 API back, 6 R4 Kafka down, 7 Kafka back, 8 /metrics,
// 9 (optional, P12.6) a second dataset persona (config/demo_personas.json): clicks in its favourite category re-rank its shelf.
// P12.7: the category chips became one searchable selector with every category (1b: the open selector, 1c: an unnamed category).
// Writes evidence/screenshots/demo-<step>.png and demo-run.json (observed values and timings of every step).
import { chromium } from 'playwright-core';
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';

const arg = (name, fallback) => {
  const i = process.argv.indexOf(`--${name}`);
  return i > -1 ? process.argv[i + 1] : fallback;
};
const outDir = arg('out', '../evidence/screenshots');
const persona = arg('persona', '251924925');
const persona2 = arg('persona2', '394300322');
const url = arg('url', 'http://localhost:5173');
const edge = arg('browser', 'C:\\Program Files (x86)\\Microsoft\\Edge\\Application\\msedge.exe');
const API_CONTAINER = 'p12-api';
const KAFKA_CONTAINER = 'adaptive-recommender-kafka';
fs.mkdirSync(outDir, { recursive: true });

const docker = (...args) => execFileSync('docker', args, { encoding: 'utf-8' }).trim();
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const steps = [];
const note = (step, data) => { steps.push({ step, at: new Date().toISOString(), ...data }); console.log(JSON.stringify({ step, ...data })); };
const shot = async (page, name) => { await page.waitForTimeout(800); await page.screenshot({ path: path.join(outDir, `demo-${name}.png`), fullPage: true }); };
const top = (page, n = 5) => page.$$eval('.recommendation-card h3', (els, k) => els.slice(0, k).map((e) => e.textContent.trim()), n);
const route = (page) => page.textContent('.panel-heading .status-pill').then((t) => t?.trim()).catch(() => '');
const health = (page) => page.textContent('.service-health strong').then((t) => t?.trim()).catch(() => '');
const selectedCategory = (page) => page.getAttribute('.category-select-trigger', 'data-selected-category').catch(() => '');
const selectedCategoryLabel = (page) => page.textContent('.category-select-value').then((t) => t?.trim()).catch(() => '');
// P12.7: pick a category in the selector the way a person does: open it, type, click the option (not a click event)
const chooseCategory = async (page, key, typed) => {
  await page.click('.category-select-trigger');
  await page.fill('[data-category-search]', typed);
  await page.click(`.category-select-option[data-category="${key}"]`);
  await page.waitForFunction((k) => document.querySelector('.category-select-trigger')?.getAttribute('data-selected-category') === k, key, { timeout: 15000 });
};
const cardTexts = (page, n = 2) => page.$$eval('.product-card', (els, k) => els.slice(0, k).map((e) => ({
  title: e.querySelector('h3')?.textContent.trim(), subtitle: e.querySelector('.product-category')?.textContent.trim() })), n);
const visibleCid = (page) => page.evaluate(() => document.body.innerText.includes('cid:') || /Cid:/.test(document.body.innerText));

const browser = await chromium.launch({ executablePath: edge, headless: true });
const page = await browser.newPage({ viewport: { width: 1280, height: 1700 } });
await page.goto(url, { waitUntil: 'networkidle' });

// 0 warm-up (not part of the demo): one throw-away click in its own session so the first measured click is not a cold-start click
await page.selectOption('#user-select', persona);
await page.waitForSelector('.recommendation-card', { timeout: 30000 });
await page.getByRole('button', { name: /Explore smartphones/ }).click();
await page.waitForFunction(() => ['updated', 'timeout'].includes(document.querySelector('[data-latency]')?.getAttribute('data-latency')), null, { timeout: 60000 }).catch(() => {});
note('0-warmup', { latency_message: (await page.textContent('[data-latency]').catch(() => ''))?.trim() });
await page.getByRole('button', { name: /New session/ }).click();
await page.waitForTimeout(3000);

// 1 persona shelf (known user, long-term ALS ranking)
await page.selectOption('#user-select', persona);
await page.waitForSelector('.recommendation-card', { timeout: 30000 });
const session = (await page.textContent('.session-id'))?.trim();
const shelf1 = await top(page);
note('1-shelf', { persona, persona_label: await page.$eval('#user-select', (el) => el.selectedOptions[0]?.textContent.trim()), session, route: await route(page), top5: shelf1,
  health: await health(page), selected_category: await selectedCategory(page), selected_category_label: await selectedCategoryLabel(page),
  explore_cards: await cardTexts(page), visible_cid_text: await visibleCid(page) });
await shot(page, '01-shelf');

// 1b the category selector, open: every category of category_popularity, A-Z by group, the unnamed ones last (no click event)
await page.click('.category-select-trigger');
await page.waitForSelector('.category-select-option', { timeout: 15000 });
const selector = await page.evaluate(() => {
  const options = [...document.querySelectorAll('.category-select-option')];
  const groups = [...document.querySelectorAll('.category-select-group')].map((g) => g.firstElementChild?.textContent.trim());
  const labels = options.map((o) => o.firstElementChild?.textContent.trim());
  const list = document.querySelector('.category-select-list');
  return { options: options.length, groups, first_labels: labels.slice(0, 3), last_labels: labels.slice(-2),
    raw_cid_labels: labels.filter((l) => l.includes('cid:')).length, truncated_labels: options.filter((o) => o.firstElementChild.scrollWidth > o.firstElementChild.clientWidth).length,
    popover_width_px: Math.round(document.querySelector('.category-select-popover').getBoundingClientRect().width), list_scrollable: list.scrollHeight > list.clientHeight };
});
await page.fill('[data-category-search]', 'sofa');
const filteredSofa = await page.$$eval('.category-select-option', (els) => els.map((e) => e.firstElementChild.textContent.trim()));
note('1b-category-selector', { viewport_width: 1280, ...selector, typed: 'sofa', filtered_labels: filteredSofa });
await page.fill('[data-category-search]', '');
await page.screenshot({ path: path.join(outDir, 'demo-01b-category-selector.png'), fullPage: false });
await page.keyboard.press('Escape');

// 1c an unnamed category (cid: key, no category_code) the owner saw as "Cordiant Cid:2053013553559896355 #12703015"
await chooseCategory(page, 'cid:2053013553559896355', '6355');
await page.waitForFunction(() => [...document.querySelectorAll('.product-card .product-category')].slice(0, 1).every((e) => /Unnamed category/.test(e.textContent)), null, { timeout: 15000 }).catch(() => {});
note('1c-unnamed-category', { selected_category: await selectedCategory(page), selected_category_label: await selectedCategoryLabel(page),
  explore_cards: await cardTexts(page), visible_cid_text: await visibleCid(page) });
await shot(page, '01c-unnamed-category');

// 2 click -> the stream updates the session intent -> the shelf changes
// four individual clicks in ONE category (smartphones): View, View, View on a second phone, Add to cart; about 1 s apart like a person
// P12.6/P12.7: the grid starts on the persona's favourite category, so smartphones are chosen in the selector first (not a click event)
await chooseCategory(page, 'electronics.smartphone', 'smartphone');
await page.waitForFunction(() => document.querySelectorAll('.product-card').length > 1 && [...document.querySelectorAll('.product-card')].slice(0, 2).every((c) => /Smartphone/.test(c.textContent)), null, { timeout: 15000 });
const phones = page.locator('.product-card', { hasText: 'Smartphone' });
const clicks = [[0, 'View'], [0, 'View'], [1, 'View'], [0, 'Add to cart']];
const t0 = Date.now();
let tLast = t0;
for (const [i, label] of clicks) {
  tLast = Date.now();
  await phones.nth(i).getByRole('button', { name: label, exact: true }).click();
  await page.waitForTimeout(1000);
}
await page.waitForFunction(() => ['updated', 'timeout'].includes(document.querySelector('[data-latency]')?.getAttribute('data-latency')), null, { timeout: 60000 }).catch(() => {});
const phase2 = await page.getAttribute('[data-latency]', 'data-latency');
const msg2 = (await page.textContent('[data-latency]'))?.trim();
const shelf2 = await top(page);
note('2-click-update', { clicks: clicks.map(([i, l]) => `${l} on smartphone #${i + 1}`), latency_phase: phase2, latency_message_ui_last_click: msg2,
  wall_ms_first_click_to_shelf_change: Date.now() - t0, wall_ms_last_click_to_shelf_change: Date.now() - tLast, route: await route(page), top5_before: shelf1, top5_after: shelf2,
  shelf_changed: JSON.stringify(shelf1) !== JSON.stringify(shelf2), badges: await page.$$eval('.recommendation-card .reason-tag', (els) => els.slice(0, 5).map((e) => e.textContent.trim())) });
await shot(page, '02-click-update');

// 3 fallback route: anonymous cold start
await page.selectOption('#user-select', 'anonymous');
await page.waitForTimeout(2500);
note('3-fallback', { persona: 'anonymous', route: await route(page), top5: await top(page) });
await shot(page, '03-fallback-anonymous');

// back to the warm persona for the failure demos (a fresh session id)
await page.selectOption('#user-select', persona);
await page.getByRole('button', { name: /New session/ }).click();
await page.waitForTimeout(3000);
await page.getByRole('button', { name: /Refresh shelf/ }).click();
await page.waitForTimeout(2500);
const before5 = await top(page);

// 4 R5: the API is killed while the page is open
let tk = Date.now();
docker('kill', API_CONTAINER);
await page.getByRole('button', { name: /Refresh shelf/ }).click();
await page.waitForSelector('.error-state', { timeout: 30000 }).catch(() => {});
const errText = (await page.textContent('.error-state').catch(() => ''))?.trim();
const errMs = Date.now() - tk;
await page.waitForFunction(() => /warning/i.test(document.querySelector('.service-health strong')?.textContent || ''), null, { timeout: 40000 }).catch(() => {});
note('4-api-killed', { shelf_error_text: errText, ms_kill_to_error_state: errMs, health_pill: await health(page), ms_kill_to_health_warning: Date.now() - tk });
await shot(page, '04-api-killed');

// 5 the API is restarted: the shelf is back and identical (stateless API)
tk = Date.now();
docker('start', API_CONTAINER);
for (let i = 0; i < 60; i += 1) {
  try { const r = await fetch('http://localhost:8000/health'); if (r.ok) break; } catch { /* not up yet */ }
  await sleep(1000);
}
const apiUpMs = Date.now() - tk;
await page.getByRole('button', { name: /Refresh shelf/ }).click();
await page.waitForFunction(() => document.querySelectorAll('.recommendation-card').length > 0 && !document.querySelector('.error-state'), null, { timeout: 30000 }).catch(() => {});
await page.waitForTimeout(1500);
const after5 = await top(page);
note('5-api-back', { ms_start_to_health_200: apiUpMs, top5_before_kill: before5, top5_after_restart: after5, identical: JSON.stringify(before5) === JSON.stringify(after5), route: await route(page) });
await shot(page, '05-api-back');

// 6 R4: Kafka is stopped, a click cannot be delivered
await page.getByRole('button', { name: /New session/ }).click();
await page.waitForSelector('.recommendation-card', { timeout: 30000 });
docker('stop', KAFKA_CONTAINER);
tk = Date.now();
await page.getByRole('button', { name: /Explore smartphones/ }).click();
await page.waitForSelector('.event-status.failed', { timeout: 40000 }).catch(() => {});
const failMsg = (await page.textContent('.event-status').catch(() => ''))?.trim();
note('6-kafka-down', { event_status: failMsg, ms_click_to_error: Date.now() - tk, shelf_still_visible: (await top(page)).length > 0, latency_phase: await page.getAttribute('[data-latency]', 'data-latency') });
await shot(page, '06-kafka-down');

// 7 Kafka is back: the same click is accepted again (the API was not restarted)
docker('start', KAFKA_CONTAINER);
tk = Date.now();
for (let i = 0; i < 90; i += 1) {
  if (docker('inspect', '-f', '{{.State.Health.Status}}', KAFKA_CONTAINER) === 'healthy') break;
  await sleep(2000);
}
const kafkaHealthyMs = Date.now() - tk;
await page.getByRole('button', { name: /New session/ }).click();
await page.waitForSelector('.recommendation-card', { timeout: 30000 });
const t7 = Date.now();
await page.getByRole('button', { name: /Explore smartphones/ }).click();
await page.waitForSelector('.event-status.accepted', { timeout: 40000 }).catch(() => {});
const acceptMs = Date.now() - t7;
await page.waitForFunction(() => ['updated', 'timeout'].includes(document.querySelector('[data-latency]')?.getAttribute('data-latency')), null, { timeout: 60000 }).catch(() => {});
note('7-kafka-back', { ms_kafka_start_to_healthy: kafkaHealthyMs, ms_click_to_accepted: acceptMs, event_status: (await page.textContent('.event-status').catch(() => ''))?.trim(),
  latency_phase: await page.getAttribute('[data-latency]', 'data-latency'), latency_message: (await page.textContent('[data-latency]').catch(() => ''))?.trim() });
await shot(page, '07-kafka-back');

// 8 API metrics (P10-T1)
await page.goto('http://localhost:8000/metrics');
const metrics = await page.textContent('body');
note('8-metrics', { has_requests_total: metrics.includes('api_requests_total'), kafka_failures_lines: metrics.split('\n').filter((l) => l.startsWith('api_kafka_produce_failures_total')) });
await page.screenshot({ path: path.join(outDir, 'demo-08-metrics.png') });

// 9 (optional, P12.6) another dataset persona: its shelf, then four clicks in its favourite category (the default selection)
await page.goto(url, { waitUntil: 'networkidle' });
await page.selectOption('#user-select', persona2);
await page.getByRole('button', { name: /New session/ }).click();
await page.waitForTimeout(3000);
await page.waitForSelector('.recommendation-card', { timeout: 30000 });
await page.waitForFunction(() => document.querySelectorAll('.product-card').length > 1 && /Sofa/.test(document.querySelector('.product-card')?.textContent || ''), null, { timeout: 15000 }).catch(() => {});
const category9 = await selectedCategory(page);
const category9Label = await selectedCategoryLabel(page);
const shelf9 = await top(page);
const cards9 = page.locator('.product-card');
const products9 = await cards9.locator('h3').evaluateAll((els) => els.slice(0, 2).map((e) => e.textContent.trim()));
const t9 = Date.now();
let t9Last = t9;
for (const [i, label] of clicks) {
  t9Last = Date.now();
  await cards9.nth(i).getByRole('button', { name: label, exact: true }).click();
  await page.waitForTimeout(1000);
}
await page.waitForFunction(() => ['updated', 'timeout'].includes(document.querySelector('[data-latency]')?.getAttribute('data-latency')), null, { timeout: 60000 }).catch(() => {});
const shelf9After = await top(page);
note('9-other-persona', { persona: persona2, persona_label: await page.$eval('#user-select', (el) => el.selectedOptions[0]?.textContent.trim()), selected_category: category9,
  selected_category_label: category9Label, clicked_products: products9, clicks: clicks.map(([i, l]) => `${l} on product #${i + 1} of the category`), latency_phase: await page.getAttribute('[data-latency]', 'data-latency'),
  latency_message_ui_last_click: (await page.textContent('[data-latency]'))?.trim(), wall_ms_first_click_to_shelf_change: Date.now() - t9, wall_ms_last_click_to_shelf_change: Date.now() - t9Last,
  route: await route(page), top5_before: shelf9, top5_after: shelf9After, shelf_changed: JSON.stringify(shelf9) !== JSON.stringify(shelf9After),
  badges: await page.$$eval('.recommendation-card .reason-tag', (els) => els.slice(0, 5).map((e) => e.textContent.trim())),
  intent: (await page.textContent('[data-intent-summary] h2').catch(() => ''))?.trim(), visible_cid_text: await visibleCid(page) });
await shot(page, '09-other-persona');

// 9b "New session" resets the selector to the persona's favourite category (P12.6-N1): choose smartphones, then New session
await chooseCategory(page, 'electronics.smartphone', 'smartphone');
const beforeReset = await selectedCategory(page);
await page.getByRole('button', { name: /New session/ }).click();
await page.waitForFunction((k) => document.querySelector('.category-select-trigger')?.getAttribute('data-selected-category') === k, category9, { timeout: 15000 }).catch(() => {});
note('9b-new-session-resets-category', { persona: persona2, selected_before: beforeReset, selected_after_new_session: await selectedCategory(page), expected: category9 });

fs.writeFileSync(path.join(outDir, 'demo-run.json'), JSON.stringify({ recorded_at: new Date().toISOString(), browser: await browser.version(), url, steps }, null, 2) + '\n');
await browser.close();

# Demo script (8-10 min) - adaptive session-aware recommendations

Recorded run: **2026-12-07, 08:21:16-08:22:40 UTC** (P12.7: one searchable category selector with every category and readable product
names, on top of P12.6: personas from `/personas`, optional step 9), headless Microsoft Edge 158.0.4370.61 driven by
`web/scripts/demo-run.mjs`, viewport 1280 px wide. Every "observed" value below is copied from `evidence/screenshots/demo-run.json`; every
screenshot is in `evidence/screenshots/`. Host free memory during this run (stack already up): before 1,955 MB, min 1,821 MB, after
2,242 MB (samples 08:21:13-08:22:46 UTC in `evidence/commands/memwatch-p12.7-20261207T081536Z.jsonl`);
during the first bring-up of the stack for an earlier run: before 6,717 MB (stack down), min 1,087 MB
(`evidence/commands/memwatch-demo-20261204T160727Z.jsonl`).

## Personas

The persona drop-down is loaded from the API (`GET /personas` = `config/demo_personas.json` on the lake keyspace), chosen by
`scripts/select_personas.py` from Gold `20261130T085535Z` / ALS `20261130T122844Z` (rule and checks in
`evidence/commands/select-personas-20261207T064148Z.txt`). Selecting a persona, or clicking "New session", sets the category selector in
"Explore products" to the persona's favourite category (anonymous: smartphones). On the fixture keyspace the drop-down shows `user-1`,
`user-2`, `user-3` and anonymous instead. The table lists the raw API keys (`cid:<id>` = a category without `category_code`); the UI never
shows them: such a category is "Unnamed category …<last 4 digits>" and its products are "<Brand> product #<id>".

| Persona (drop-down label) | Favourite category | October events | Route | Top 5 through the API (product id, category) |
|---|---|---|---|---|
| 251924925 · kitchen hob | `appliances.kitchen.hob` | 10 | known_user | 1005115 electronics.smartphone; 2601299 cid:2053013563970159485; 38900019 cid:2085718636156158307; 2601260 cid:2053013563970159485; 17200570 furniture.living_room.sofa |
| 244951053 · smartphone | `electronics.smartphone` | 15 | known_user | 1004856, 1004833, 1004750, 1004659, 1004767 (all electronics.smartphone) |
| 301823874 · notebook | `computers.notebook` | 12 | known_user | 1306650, 1307073, 1307310, 1307366, 1307350 (all computers.notebook) |
| 447867972 · shoes keds | `apparel.shoes.keds` | 31 | known_user | 28718083 apparel.shoes.keds; 28715757 apparel.shoes.keds; 1004659 electronics.smartphone; 55000008 apparel.costume; 4804056 electronics.audio.headphone |
| 394300322 · living room sofa | `furniture.living_room.sofa` | 26 | known_user | 1004767 electronics.smartphone; 17200570 furniture.living_room.sofa; 4804056 electronics.audio.headphone; 17200728 furniture.living_room.sofa; 17200651 furniture.living_room.sofa |
| anonymous · Cold start | none | - | global_popular | 1004856, 1004767, 1005115, 1004833 electronics.smartphone; 4804056 electronics.audio.headphone |

## 0. Preparation (before the examiners arrive, about 5 min)

```bash
python scripts/tasks.py up                                                     # Kafka, Cassandra, HDFS (about 1-2 min)
python scripts/tasks.py stream-start --keyspace lake --run-id demo-<YYYYMMDDTHHMMSSZ>   # streaming service, lake keyspace, fresh checkpoint
docker rm -f p12-api                                                           # a stopped p12-api from an earlier run would block the name
docker compose run -d --name p12-api -p 8000:8000 -e API_PRODUCE_TO_KAFKA=true spark-runner \
    uvicorn api.main:app --host 0.0.0.0 --port 8000                            # API on :8000, lake keyspace `ecommerce`
cd web && npm run dev                                                          # UI on http://localhost:5173 (proxies the API paths to :8000)
```

PowerShell (Windows), one line, from the repository root (`npm run dev` opens in its own window):

```powershell
python scripts/tasks.py up; $id = "demo-" + (Get-Date).ToUniversalTime().ToString("yyyyMMddTHHmmssZ"); python scripts/tasks.py stream-start --keyspace lake --run-id $id; docker rm -f p12-api; docker compose run -d --name p12-api -p 8000:8000 -e API_PRODUCE_TO_KAFKA=true spark-runner uvicorn api.main:app --host 0.0.0.0 --port 8000; Start-Process -WorkingDirectory web npm -ArgumentList "run","dev"
```

Checks: http://localhost:8000/health shows `Cassandra cluster online (... keyspace=ecommerce)`; http://localhost:5173 shows "Serving status: Healthy".
**Warm-up click (do it, do not show it):** select persona `251924925`, click "Explore smartphones" once (it also sets the category
selector to smartphones), wait for "updated in X s", then click "New session" (it puts the selector back on the persona's favourite
category). The first click after the stream starts is slower (warm-up observed: 9.9 s in the first recorded run, 4.3 s in this one).

The whole demo can also be replayed unattended (about 80 s). **Rehearsals must write elsewhere** so the recorded screenshots are not overwritten:
`cd web && node scripts/demo-run.mjs --out ../evidence/screenshots/rehearsal`.

**Category selector (P12.7).** "Explore products" has one selector labelled "Category" instead of the P12.6 chip row. Click it, type to
filter (label or key, e.g. `sofa`, `6355`), then click an entry or use the arrow keys and Enter; Escape closes it. It lists every category
of `category_popularity` (`GET /categories?all=true`, 493 in the lake keyspace), alphabetically by group and label ("Furniture › Living
room › Sofa"), the "Unnamed category …xxxx" entries last; the number on the right of an entry is its product count. Choosing a category is
not an event: only View / Add to cart are sent to Kafka.

## Steps

| # | What to do (URL http://localhost:5173 unless stated) | Expected | Observed in the recorded run | Time | Screenshot |
|---|---|---|---|---|---|
| 1 | Persona drop-down: **251924925 · kitchen hob** | Known-user shelf from long-term ALS candidates, route pill "Known user", ranking recipe dominated by long-term preference and popularity; the category selector shows the persona's favourite category | Route "Known user"; top 5: Apple Smartphone #1005115, Dauscher product #2601299, Product #38900019, Dauscher product #2601260, Generic Sofa #17200570; header "Healthy"; selector "Appliances › Kitchen › Hob" (reset by "New session" after the warm-up); first cards "Gefest Hob #4500301", "Hansa Hob #4501997" (subtitle "Appliances › Kitchen › Hob"); no `cid:` text on the page | not timed (the script waits for the first card) | `demo-01-shelf.png` |
| 1b (optional) | Open the **Category** selector, type `sofa`, then clear the text and press Escape | Every category, A-Z by group, unnamed last, full labels; typing filters | 493 entries in 14 groups (Accessories ... Stationery, then Unnamed); first "Accessories › Bag", "Accessories › Umbrella", "Accessories › Wallet"; last "Unnamed category …9865", "Unnamed category …9933"; 0 raw `cid:` labels, 0 truncated labels, drop-down 441 px wide in the 1280 px window; `sofa` leaves "Furniture › Living room › Sofa" | a few s | `demo-01b-category-selector.png` |
| 1c (optional) | In the selector type `6355` and pick **Unnamed category …6355** | Products of a category without `category_code` get readable names | Selector "Unnamed category …6355"; cards "Cordiant product #12703015", "Cordiant product #12703498", subtitle "Unnamed category …6355"; no `cid:` text on the page | a few s | `demo-01c-unnamed-category.png` |
| 2 | In the **Category** selector type `smartphone` and pick **Electronics › Smartphone**, then four clicks in ONE category, about 1 s apart: **View** on the first smartphone, **View** again, **View** on the second smartphone, **Add to cart** on the first | Each click: "accepted by Kafka · waiting for the stream"; the session intent bar fills with smartphones; within about 4-9 s after the last click the shelf re-ranks to smartphones with "session intent" / "session category popular" badges | "updated in 7.5 s" (UI, last click -> rendered update); 10.7 s from the first click (10,734 ms; 7,606 ms from the last); route still "Known user"; top 5 after: Apple Smartphone #1005115, Samsung Smartphone #1004856, #1004767, #1004833, #1004870; badges "session intent", "session category popular" | about 11 s | `demo-02-click-update.png` |
| 3 | Persona drop-down: **anonymous · Cold start** | No ALS candidates -> fallback route, pill "Cold-start fallback", popular items | Route "Cold-start fallback"; top 5: Samsung Smartphone #1004856, #1004767, Apple Smartphone #1005115, Samsung Smartphone #1004833, Apple Headphone #4804056 | shown within the script's fixed 2.5 s wait | `demo-03-fallback-anonymous.png` |
| 4 | Back to **251924925**, click **New session**, then **R5**: in a terminal `docker kill p12-api`, then click **Refresh shelf** | The shelf shows "Recommendation service unavailable. Check that the API and serving layer are running."; the header turns "Warning" at the same time (the failed request triggers a health check) | Error state 10.2 s after the kill (10,165 ms; the UI gives up on a request after 8 s); header "Warning" 10.2 s after the kill (10,170 ms) | about 10 s | `demo-04-api-killed.png` |
| 5 | `docker start p12-api`, then **Refresh shelf** | The same shelf as before the kill: the API is stateless | API `/health` 200 after 3.4 s (3,394 ms); top 5 identical before the kill and after the restart (`identical: true`) | about 6 s | `demo-05-api-back.png` |
| 6 | Click **New session**, then **R4**: `docker stop adaptive-recommender-kafka`, then click **Explore smartphones** | The click is NOT accepted: the timeline shows "failed (503 KAFKA_UNAVAILABLE) · recommendation shelf not updated"; the shelf stays visible (it reads Cassandra) | "View failed (503 KAFKA_UNAVAILABLE) · recommendation shelf not updated" 2.4 s after the click (2,414 ms, measured in the browser: API deadline plus round trip and render; D-34 deadline at the API: 2.3 s); shelf still visible; header "Healthy" (the API is up, only Kafka is down) | about 3 s | `demo-06-kafka-down.png` |
| 7 | `docker start adaptive-recommender-kafka`, wait until it is healthy, **New session**, **Explore smartphones** | Accepted again without restarting the API; the stream (still running) updates the intent | Kafka healthy 8.4 s after start (8,367 ms); click accepted in 0.3 s (252 ms); "updated in 4.4 s" | about 20 s | `demo-07-kafka-back.png` |
| 8 | Open http://localhost:8000/metrics | Prometheus counters of the demo (P10-T1) | `api_requests_total` present; `api_kafka_produce_failures_total{reason="timeout"} 3.0` = the three clicks of step 6 (D-34 deadline) | about 10 s | `demo-08-metrics.png` |
| 9 (optional) | Back to http://localhost:5173, persona **394300322 · living room sofa**, **New session**; the selector shows "Furniture › Living room › Sofa"; four clicks as in step 2 on the first two sofas (View, View, View on the second, Add to cart on the first) | Known-user shelf of a second dataset persona; after the clicks the shelf re-ranks to its favourite category with "session intent" badges | Selector `furniture.living_room.sofa` ("Furniture › Living room › Sofa"); clicked "Generic Sofa #17200570", "Generic Sofa #17200651"; top 5 before: Samsung Smartphone #1004767, Generic Sofa #17200570, Apple Headphone #4804056, Rals Sofa #17200728, Generic Sofa #17200651; "updated in 6.5 s" (last click), 9.7 s from the first (9,746 ms); route "Known user"; top 5 after: Generic Sofa #17200570, Rals Sofa #17200728, Generic Sofa #17200651, Generic Sofa #17200559, Generic Sofa #17200829, all "session intent"; intent "Exploring Sofa" | about 15 s | `demo-09-other-persona.png` |
| 9b (optional, not filmed) | Pick **Electronics › Smartphone** in the selector, then click **New session** | "New session" puts the selector back on the persona's favourite category (P12.6-N1) | Before: `electronics.smartphone`; after New session: `furniture.living_room.sofa` (expected `furniture.living_room.sofa`) | a few s | none (`demo-run.json` step `9b-new-session-resets-category`) |

Optional (1 min, no live run): Airflow `daily_batch` Grid and Graph of the owner's run: `evidence/airflow/grid_green_manual_02122026.png`,
`evidence/airflow/graph.png` (11 green tasks, 54 min 11 s).

Talking points per step: step 2 = Kafka -> Structured Streaming (30-min windows, watermark 10 min) -> Cassandra `session_intent_v2` -> API
re-rank (`common/scoring.py`); step 3 = fallback routes; steps 4-7 = P8 R5 / R4 (the API never writes intent; Kafka down gives a fast 503,
not a hang); step 8 = API-level monitoring only; step 9 = the same mechanism for a different real user and category (personas chosen by
a recorded, deterministic rule; the category selector lists every category from `/categories?all=true`, and products of unnamed
`cid:` categories are shown as "<Brand> product #<id>" / "Unnamed category …xxxx").

## If a step fails during the defense

| Symptom | Show instead | Recover with |
|---|---|---|
| UI does not load / "API offline" | `demo-01-shelf.png` | `docker start p12-api` (or the `docker compose run ... p12-api` command above); `cd web && npm run dev` |
| Step 2: "stream not updated after 15 s" | `demo-02-click-update.png`; say: first clicks after a stream start can take longer (warm-up 9.9 s) | check `docker ps` for `codebase-spark-stream-1`; restart: `python scripts/tasks.py stream-stop` then `stream-start --keyspace lake --run-id demo-<new id>`; click again after about 1 min |
| Step 9: the drop-down has no 394300322 | `demo-09-other-persona.png` | `config/demo_personas.json` missing or the API runs on the fixture keyspace: check `http://localhost:8000/personas` |
| Category selector shows "… categories" and an empty list ("Categories unavailable") | `demo-01b-category-selector.png` | the API was unreachable when the page loaded: check `http://localhost:8000/categories?all=true`, then reload the page |
| Step 3 shows a known-user shelf | `demo-03-fallback-anonymous.png` | make sure the persona is `anonymous` and click Refresh shelf |
| Step 4/5: API does not come back | `demo-04-api-killed.png`, `demo-05-api-back.png` | `docker start p12-api`; `curl http://localhost:8000/health` |
| Step 6/7: Kafka does not come back or the click stays failed | `demo-06-kafka-down.png`, `demo-07-kafka-back.png` | `docker start adaptive-recommender-kafka`; wait for `healthy` in `docker ps`; New session; click again |
| Laptop out of memory (host free below about 1 GB) | all `demo-0*.png` in order | close the browser tabs / IDE; `docker stop` the API and stream, then restart them |

Earlier attempts are kept: `evidence/screenshots/demo-attempt-1-before-ui-timeout/` (the shelf hung on "Re-ranking ..." with the API killed:
no fetch timeout in the UI, fixed in `web/src/App.jsx`; plus a stale-shelf comparison in the script and a cold first click of 11.8 s) and
`evidence/screenshots/demo-attempt-2-interrupted/`; the run verified in REVIEW-P12.1 (before the polish) is in
`evidence/screenshots/demo-attempt-3-before-polish/`; the 2026-12-04 run of steps 1-8 (before the personas and category chips) is in
`evidence/screenshots/demo-attempt-4-before-personas/` (with `WHY.txt`); the P12.6 recording verified in REVIEW-P12.6 (category chips,
raw `cid:` names on unnamed products) is in `evidence/screenshots/demo-attempt-5-before-category-selector/` (with `WHY.txt`). Full
rehearsals of the script are in `evidence/screenshots/rehearsal-p12.6/` and `evidence/screenshots/rehearsal-p12.7/` (P12.7, all steps).

# Course evidence - S10 October (P3-T5 + P3-T6)

- run_id `20261130T125318Z`, Gold run `20261130T085535Z`, Silver runs `['20261130T070645Z']`
- input: 4243275 Silver rows, max(event_time) = 2019-10-31 23:59:55 (October only)
- `spark.sql.iceberg.vectorization.enabled=false`; shuffle partitions 64; driver memory 4g; master local[4]
- every plan below is `df.explain("formatted")` output stored verbatim; timings are single measurements (usage evidence, the comparisons that count are P7)


## 1. Window function: rolling 7-day views per category (S10, October)

`range between 6 preceding and current row` over `day_no` (calendar days, so a missing day is a gap, not a shifted row). The window needs all rows of one category in one partition: see the `Exchange hashpartitioning(category_key)` + `Sort` + `Window` nodes in the plan.

| category_key | event_date | views | day_no | views_7d |
|---|---|---|---|---|
| electronics.smartphone | 2019-10-31 | 30971 | 30 | 226924 |
| cid:2053013553559896355 | 2019-10-31 | 5349 | 30 | 33280 |
| electronics.clocks | 2019-10-31 | 3483 | 30 | 25549 |
| computers.notebook | 2019-10-31 | 3166 | 30 | 23975 |
| electronics.video.tv | 2019-10-31 | 3180 | 30 | 23710 |
| electronics.audio.headphone | 2019-10-31 | 2972 | 30 | 21708 |
| appliances.kitchen.refrigerators | 2019-10-31 | 2506 | 30 | 18249 |
| appliances.kitchen.washer | 2019-10-31 | 2137 | 30 | 18245 |
| cid:2053013557024391671 | 2019-10-31 | 2462 | 30 | 17123 |
| appliances.environment.vacuum | 2019-10-31 | 2094 | 30 | 16256 |

```
== Physical Plan ==
AdaptiveSparkPlan (12)
+- TakeOrderedAndProject (11)
   +- Filter (10)
      +- Window (9)
         +- Sort (8)
            +- Exchange (7)
               +- HashAggregate (6)
                  +- Exchange (5)
                     +- HashAggregate (4)
                        +- Project (3)
                           +- Filter (2)
                              +- BatchScan lake.silver.events (1)


(1) BatchScan lake.silver.events
Output [5]: [event_time#48, event_type#49, category_key#53, sample_bucket#60, event_date#61]
lake.silver.events (branch=null) [filters=event_time IS NOT NULL, sample_bucket IS NOT NULL, event_type IS NOT NULL, event_time >= 1569888000000000, event_time < 1572566400000000, sample_bucket >= 0, sample_bucket <= 9, event_type = 'view', groupedBy=]

(2) Filter
Input [5]: [event_time#48, event_type#49, category_key#53, sample_bucket#60, event_date#61]
Condition : ((((isnotnull(sample_bucket#60) AND isnotnull(event_type#49)) AND (sample_bucket#60 >= 0)) AND (sample_bucket#60 <= 9)) AND (event_type#49 = view))

(3) Project
Output [2]: [category_key#53, event_date#61]
Input [5]: [event_time#48, event_type#49, category_key#53, sample_bucket#60, event_date#61]

(4) HashAggregate
Input [2]: [category_key#53, event_date#61]
Keys [2]: [category_key#53, event_date#61]
Functions [1]: [partial_count(1)]
Aggregate Attributes [1]: [count#304L]
Results [3]: [category_key#53, event_date#61, count#305L]

(5) Exchange
Input [3]: [category_key#53, event_date#61, count#305L]
Arguments: hashpartitioning(category_key#53, event_date#61, 64), ENSURE_REQUIREMENTS, [plan_id=209]

(6) HashAggregate
Input [3]: [category_key#53, event_date#61, count#305L]
Keys [2]: [category_key#53, event_date#61]
Functions [1]: [count(1)]
Aggregate Attributes [1]: [count(1)#282L]
Results [4]: [category_key#53, event_date#61, count(1)#282L AS views#283L, datediff(event_date#61, 2019-10-01) AS day_no#287]

(7) Exchange
Input [4]: [category_key#53, event_date#61, views#283L, day_no#287]
Arguments: hashpartitioning(category_key#53, 64), ENSURE_REQUIREMENTS, [plan_id=212]

(8) Sort
Input [4]: [category_key#53, event_date#61, views#283L, day_no#287]
Arguments: [category_key#53 ASC NULLS FIRST, day_no#287 ASC NULLS FIRST], false, 0

(9) Window
Input [4]: [category_key#53, event_date#61, views#283L, day_no#287]
Arguments: [sum(views#283L) windowspecdefinition(category_key#53, day_no#287 ASC NULLS FIRST, specifiedwindowframe(RangeFrame, -6, currentrow$())) AS views_7d#293L], [category_key#53], [day_no#287 ASC NULLS FIRST]

(10) Filter
Input [5]: [category_key#53, event_date#61, views#283L, day_no#287, views_7d#293L]
Condition : (isnotnull(event_date#61) AND (event_date#61 = 2019-10-31))

(11) TakeOrderedAndProject
Input [5]: [category_key#53, event_date#61, views#283L, day_no#287, views_7d#293L]
Arguments: 10, [views_7d#293L DESC NULLS LAST], [category_key#53, event_date#61, views#283L, day_no#287, views_7d#293L]

(12) AdaptiveSparkPlan
Output [5]: [category_key#53, event_date#61, views#283L, day_no#287, views_7d#293L]
Arguments: isFinalPlan=false
```


## 2. Pivot / unpivot (event types per category, S10 October)

Pivot with an explicit value list (no extra job to discover the values), then `DataFrame.unpivot` back to the long shape. The Gold job uses the same pair for `user_profiles` / `user_category_long` and checks that the wide cell sum equals the long event sum (quality check `pivot_unpivot_consistent`).

Wide:

| category_key | view | cart | purchase |
|---|---|---|---|
| cid:2053013553559896355 | 184358 | 2205 | 4494 |
| computers.notebook | 112636 | 1588 | 1545 |
| electronics.clocks | 130165 | 1960 | 1788 |
| electronics.smartphone | 1058841 | 54621 | 33695 |
| electronics.video.tv | 107025 | 3617 | 2417 |

Long (unpivot):

| category_key | event_type | events |
|---|---|---|
| cid:2053013553559896355 | cart | 2205 |
| cid:2053013553559896355 | purchase | 4494 |
| cid:2053013553559896355 | view | 184358 |
| computers.notebook | cart | 1588 |
| computers.notebook | purchase | 1545 |
| computers.notebook | view | 112636 |
| electronics.clocks | cart | 1960 |
| electronics.clocks | purchase | 1788 |
| electronics.clocks | view | 130165 |
| electronics.smartphone | cart | 54621 |
| electronics.smartphone | purchase | 33695 |
| electronics.smartphone | view | 1058841 |
| electronics.video.tv | cart | 3617 |
| electronics.video.tv | purchase | 2417 |
| electronics.video.tv | view | 107025 |

Plan of the pivot:

```
== Physical Plan ==
AdaptiveSparkPlan (13)
+- Project (12)
   +- HashAggregate (11)
      +- Exchange (10)
         +- HashAggregate (9)
            +- HashAggregate (8)
               +- HashAggregate (7)
                  +- HashAggregate (6)
                     +- Exchange (5)
                        +- HashAggregate (4)
                           +- Project (3)
                              +- Filter (2)
                                 +- BatchScan lake.silver.events (1)


(1) BatchScan lake.silver.events
Output [4]: [event_time#48, event_type#49, category_key#53, sample_bucket#60]
lake.silver.events (branch=null) [filters=event_time IS NOT NULL, sample_bucket IS NOT NULL, event_time >= 1569888000000000, event_time < 1572566400000000, sample_bucket >= 0, sample_bucket <= 9, category_key IN ('electronics.smartphone', 'cid:2053013553559896355', 'electronics.clocks', 'computers.notebook', 'electronics.video.tv'), groupedBy=]

(2) Filter
Input [4]: [event_time#48, event_type#49, category_key#53, sample_bucket#60]
Condition : (((isnotnull(sample_bucket#60) AND (sample_bucket#60 >= 0)) AND (sample_bucket#60 <= 9)) AND category_key#53 IN (electronics.smartphone,cid:2053013553559896355,electronics.clocks,computers.notebook,electronics.video.tv))

(3) Project
Output [2]: [event_type#49, category_key#53]
Input [4]: [event_time#48, event_type#49, category_key#53, sample_bucket#60]

(4) HashAggregate
Input [2]: [event_type#49, category_key#53]
Keys [2]: [category_key#53, event_type#49]
Functions [1]: [partial_count(1)]
Aggregate Attributes [1]: [count#388L]
Results [3]: [category_key#53, event_type#49, count#389L]

(5) Exchange
Input [3]: [category_key#53, event_type#49, count#389L]
Arguments: hashpartitioning(category_key#53, event_type#49, 64), ENSURE_REQUIREMENTS, [plan_id=653]

(6) HashAggregate
Input [3]: [category_key#53, event_type#49, count#389L]
Keys [2]: [category_key#53, event_type#49]
Functions [1]: [count(1)]
Aggregate Attributes [1]: [count(1)#345L]
Results [3]: [category_key#53, event_type#49, count(1)#345L AS count#346L]

(7) HashAggregate
Input [3]: [category_key#53, event_type#49, count#346L]
Keys [2]: [category_key#53, event_type#49]
Functions [1]: [partial_sum(count#346L)]
Aggregate Attributes [1]: [sum#386L]
Results [3]: [category_key#53, event_type#49, sum#387L]

(8) HashAggregate
Input [3]: [category_key#53, event_type#49, sum#387L]
Keys [2]: [category_key#53, event_type#49]
Functions [1]: [sum(count#346L)]
Aggregate Attributes [1]: [sum(count#346L)#353L]
Results [3]: [category_key#53, event_type#49, sum(count#346L)#353L AS sum(count)#355L]

(9) HashAggregate
Input [3]: [category_key#53, event_type#49, sum(count)#355L]
Keys [1]: [category_key#53]
Functions [1]: [partial_pivotfirst(event_type#49, sum(count)#355L, view, cart, purchase, 0, 0)]
Aggregate Attributes [3]: [view#356L, cart#357L, purchase#358L]
Results [4]: [category_key#53, view#359L, cart#360L, purchase#361L]

(10) Exchange
Input [4]: [category_key#53, view#359L, cart#360L, purchase#361L]
Arguments: hashpartitioning(category_key#53, 64), ENSURE_REQUIREMENTS, [plan_id=659]

(11) HashAggregate
Input [4]: [category_key#53, view#359L, cart#360L, purchase#361L]
Keys [1]: [category_key#53]
Functions [1]: [pivotfirst(event_type#49, sum(count)#355L, view, cart, purchase, 0, 0)]
Aggregate Attributes [1]: [pivotfirst(event_type#49, sum(count)#355L, view, cart, purchase, 0, 0)#362]
Results [2]: [category_key#53, pivotfirst(event_type#49, sum(count)#355L, view, cart, purchase, 0, 0)#362 AS __pivot_sum(count) AS `sum(count)`#363]

(12) Project
Output [4]: [category_key#53, __pivot_sum(count) AS `sum(count)`#363[0] AS view#364L, __pivot_sum(count) AS `sum(count)`#363[1] AS cart#365L, __pivot_sum(count) AS `sum(count)`#363[2] AS purchase#366L]
Input [2]: [category_key#53, __pivot_sum(count) AS `sum(count)`#363]

(13) AdaptiveSparkPlan
Output [4]: [category_key#53, view#364L, cart#365L, purchase#366L]
Arguments: isFinalPlan=false
```


## 3. Custom aggregation: median intra-session gap per user (`applyInPandas`)

No built-in aggregate does this: each user's events must be ordered by time inside every session, differenced, and only then reduced to a median. `groupBy(user_id).applyInPandas` gives each user's rows to one pandas function (grouped-map Arrow UDF). Source of the function used by the Gold job:

```python
def _median_gap(pdf):
    """applyInPandas body: one user's events -> median gap (s) between consecutive same-session events."""
    import pandas as pd

    s = pdf.sort_values(["user_session", "ts"], kind="mergesort")
    gaps = s.groupby("user_session", sort=False, dropna=False)["ts"].diff().dropna()
    return pd.DataFrame({"user_id": [pdf["user_id"].iloc[0]],
                         "n_sessions": [int(s["user_session"].nunique(dropna=False))],
                         "n_gaps": [int(len(gaps))],
                         "median_intra_session_gap_s": [float(gaps.median()) if len(gaps) else None]})
```

Run on the October `sample_bucket = 0` slice of S10 (S1, 30.78 s): `{"users": 30429, "users_with_gap": 21913, "median": 40.0}`.

Stored result in Gold run `20261130T085535Z` (`user_profiles.median_intra_session_gap_s`), top users by sessions:

| user_id | sessions | median_intra_session_gap_s |
|---|---|---|
| 528222373 | 218 | 21.0 |
| 523346203 | 182 | 13.0 |
| 538340540 | 182 | 120.0 |
| 512386086 | 181 | 47.5 |
| 549356080 | 162 | 21.0 |
| 512465470 | 147 | 29.0 |
| 512576856 | 137 | 17.0 |
| 512771282 | 135 | 20.0 |

Plan (note `FlatMapGroupsInPandas` / `ArrowEvalPython` after the hash exchange on `user_id`):

```
== Physical Plan ==
AdaptiveSparkPlan (8)
+- Project (7)
   +- FlatMapGroupsInPandas (6)
      +- Sort (5)
         +- Exchange (4)
            +- Project (3)
               +- Filter (2)
                  +- BatchScan lake.silver.events (1)


(1) BatchScan lake.silver.events
Output [4]: [event_time#48, user_id#56, user_session#57, sample_bucket#60]
lake.silver.events (branch=null) [filters=event_time IS NOT NULL, sample_bucket IS NOT NULL, event_time >= 1569888000000000, event_time < 1572566400000000, sample_bucket >= 0, sample_bucket <= 9, groupedBy=]

(2) Filter
Input [4]: [event_time#48, user_id#56, user_session#57, sample_bucket#60]
Condition : (((isnotnull(sample_bucket#60) AND (sample_bucket#60 >= 0)) AND (sample_bucket#60 <= 9)) AND (pmod(xxhash64(user_id#56, 42), 100) = 0))

(3) Project
Output [4]: [user_id#56, user_id#56, coalesce(user_session#57, ) AS user_session#729, cast(event_time#48 as bigint) AS ts#730L]
Input [4]: [event_time#48, user_id#56, user_session#57, sample_bucket#60]

(4) Exchange
Input [4]: [user_id#56, user_id#56, user_session#729, ts#730L]
Arguments: hashpartitioning(user_id#56, 64), ENSURE_REQUIREMENTS, [plan_id=1285]

(5) Sort
Input [4]: [user_id#56, user_id#56, user_session#729, ts#730L]
Arguments: [user_id#56 ASC NULLS FIRST], false, 0

(6) FlatMapGroupsInPandas
Input [4]: [user_id#56, user_id#56, user_session#729, ts#730L]
Arguments: [user_id#56], _median_gap(user_id#56, user_session#729, ts#730L)#737, [user_id#738, n_sessions#739L, n_gaps#740L, median_intra_session_gap_s#741]

(7) Project
Output [4]: [user_id#738, n_sessions#739L, n_gaps#740L, CASE WHEN isnan(median_intra_session_gap_s#741) THEN null ELSE median_intra_session_gap_s#741 END AS median_intra_session_gap_s#746]
Input [4]: [user_id#738, n_sessions#739L, n_gaps#740L, median_intra_session_gap_s#741]

(8) AdaptiveSparkPlan
Output [4]: [user_id#738, n_sessions#739L, n_gaps#740L, median_intra_session_gap_s#746]
Arguments: isFinalPlan=false
```


## 4. Broadcast hash join vs sort-merge join

Query: S10 October events JOIN `gold.product_stats` (run `20261130T085535Z`) ON product_id, count per brand. AQE disabled for the two plans so the physical join stays the one that was planned.

**With `broadcast(product_stats)`** (single measurement, 2.02 s; contains `BroadcastHashJoin`: True):

```
== Physical Plan ==
* Sort (14)
+- Exchange (13)
   +- * HashAggregate (12)
      +- Exchange (11)
         +- * HashAggregate (10)
            +- * Project (9)
               +- * BroadcastHashJoin Inner BuildRight (8)
                  :- * Project (3)
                  :  +- * Filter (2)
                  :     +- BatchScan lake.silver.events (1)
                  +- BroadcastExchange (7)
                     +- * Project (6)
                        +- * Filter (5)
                           +- BatchScan lake.gold.product_stats (4)


(1) BatchScan lake.silver.events
Output [3]: [event_time#48, product_id#50L, sample_bucket#60]
lake.silver.events (branch=null) [filters=event_time IS NOT NULL, sample_bucket IS NOT NULL, event_time >= 1569888000000000, event_time < 1572566400000000, sample_bucket >= 0, sample_bucket <= 9, product_id IS NOT NULL, groupedBy=]

(2) Filter [codegen id : 2]
Input [3]: [event_time#48, product_id#50L, sample_bucket#60]
Condition : (((isnotnull(sample_bucket#60) AND (sample_bucket#60 >= 0)) AND (sample_bucket#60 <= 9)) AND isnotnull(product_id#50L))

(3) Project [codegen id : 2]
Output [1]: [product_id#50L]
Input [3]: [event_time#48, product_id#50L, sample_bucket#60]

(4) BatchScan lake.gold.product_stats
Output [3]: [product_id#874L, brand#878, run_id#887]
lake.gold.product_stats (branch=null) [filters=run_id IS NOT NULL, run_id = '20261130T085535Z', product_id IS NOT NULL, groupedBy=]

(5) Filter [codegen id : 1]
Input [3]: [product_id#874L, brand#878, run_id#887]
Condition : isnotnull(product_id#874L)

(6) Project [codegen id : 1]
Output [2]: [product_id#874L, brand#878]
Input [3]: [product_id#874L, brand#878, run_id#887]

(7) BroadcastExchange
Input [2]: [product_id#874L, brand#878]
Arguments: HashedRelationBroadcastMode(List(input[0, bigint, true]),false), [plan_id=1340]

(8) BroadcastHashJoin [codegen id : 2]
Left keys [1]: [product_id#50L]
Right keys [1]: [product_id#874L]
Join type: Inner
Join condition: None

(9) Project [codegen id : 2]
Output [1]: [brand#878]
Input [3]: [product_id#50L, product_id#874L, brand#878]

(10) HashAggregate [codegen id : 2]
Input [1]: [brand#878]
Keys [1]: [brand#878]
Functions [1]: [partial_count(1)]
Aggregate Attributes [1]: [count#931L]
Results [2]: [brand#878, count#932L]

(11) Exchange
Input [2]: [brand#878, count#932L]
Arguments: hashpartitioning(brand#878, 64), ENSURE_REQUIREMENTS, [plan_id=1346]

(12) HashAggregate [codegen id : 3]
Input [2]: [brand#878, count#932L]
Keys [1]: [brand#878]
Functions [1]: [count(1)]
Aggregate Attributes [1]: [count(1)#921L]
Results [2]: [brand#878, count(1)#921L AS count#922L]

(13) Exchange
Input [2]: [brand#878, count#922L]
Arguments: rangepartitioning(count#922L DESC NULLS LAST, 64), ENSURE_REQUIREMENTS, [plan_id=1350]

(14) Sort [codegen id : 4]
Input [2]: [brand#878, count#922L]
Arguments: [count#922L DESC NULLS LAST], true, 0
```

**Without broadcast** (`spark.sql.autoBroadcastJoinThreshold=-1`; single measurement, 2.88 s; contains `SortMergeJoin`: True):

```
== Physical Plan ==
* Sort (17)
+- Exchange (16)
   +- * HashAggregate (15)
      +- Exchange (14)
         +- * HashAggregate (13)
            +- * Project (12)
               +- * SortMergeJoin Inner (11)
                  :- * Sort (5)
                  :  +- Exchange (4)
                  :     +- * Project (3)
                  :        +- * Filter (2)
                  :           +- BatchScan lake.silver.events (1)
                  +- * Sort (10)
                     +- Exchange (9)
                        +- * Project (8)
                           +- * Filter (7)
                              +- BatchScan lake.gold.product_stats (6)


(1) BatchScan lake.silver.events
Output [3]: [event_time#48, product_id#50L, sample_bucket#60]
lake.silver.events (branch=null) [filters=event_time IS NOT NULL, sample_bucket IS NOT NULL, event_time >= 1569888000000000, event_time < 1572566400000000, sample_bucket >= 0, sample_bucket <= 9, product_id IS NOT NULL, groupedBy=]

(2) Filter [codegen id : 1]
Input [3]: [event_time#48, product_id#50L, sample_bucket#60]
Condition : (((isnotnull(sample_bucket#60) AND (sample_bucket#60 >= 0)) AND (sample_bucket#60 <= 9)) AND isnotnull(product_id#50L))

(3) Project [codegen id : 1]
Output [1]: [product_id#50L]
Input [3]: [event_time#48, product_id#50L, sample_bucket#60]

(4) Exchange
Input [1]: [product_id#50L]
Arguments: hashpartitioning(product_id#50L, 64), ENSURE_REQUIREMENTS, [plan_id=1515]

(5) Sort [codegen id : 2]
Input [1]: [product_id#50L]
Arguments: [product_id#50L ASC NULLS FIRST], false, 0

(6) BatchScan lake.gold.product_stats
Output [3]: [product_id#874L, brand#878, run_id#887]
lake.gold.product_stats (branch=null) [filters=run_id IS NOT NULL, run_id = '20261130T085535Z', product_id IS NOT NULL, groupedBy=]

(7) Filter [codegen id : 3]
Input [3]: [product_id#874L, brand#878, run_id#887]
Condition : isnotnull(product_id#874L)

(8) Project [codegen id : 3]
Output [2]: [product_id#874L, brand#878]
Input [3]: [product_id#874L, brand#878, run_id#887]

(9) Exchange
Input [2]: [product_id#874L, brand#878]
Arguments: hashpartitioning(product_id#874L, 64), ENSURE_REQUIREMENTS, [plan_id=1524]

(10) Sort [codegen id : 4]
Input [2]: [product_id#874L, brand#878]
Arguments: [product_id#874L ASC NULLS FIRST], false, 0

(11) SortMergeJoin [codegen id : 5]
Left keys [1]: [product_id#50L]
Right keys [1]: [product_id#874L]
Join type: Inner
Join condition: None

(12) Project [codegen id : 5]
Output [1]: [brand#878]
Input [3]: [product_id#50L, product_id#874L, brand#878]

(13) HashAggregate [codegen id : 5]
Input [1]: [brand#878]
Keys [1]: [brand#878]
Functions [1]: [partial_count(1)]
Aggregate Attributes [1]: [count#955L]
Results [2]: [brand#878, count#956L]

(14) Exchange
Input [2]: [brand#878, count#956L]
Arguments: hashpartitioning(brand#878, 64), ENSURE_REQUIREMENTS, [plan_id=1533]

(15) HashAggregate [codegen id : 6]
Input [2]: [brand#878, count#956L]
Keys [1]: [brand#878]
Functions [1]: [count(1)]
Aggregate Attributes [1]: [count(1)#945L]
Results [2]: [brand#878, count(1)#945L AS count#946L]

(16) Exchange
Input [2]: [brand#878, count#946L]
Arguments: rangepartitioning(count#946L DESC NULLS LAST, 64), ENSURE_REQUIREMENTS, [plan_id=1537]

(17) Sort [codegen id : 7]
Input [2]: [brand#878, count#946L]
Arguments: [count#946L DESC NULLS LAST], true, 0
```

Same answer: True. Both sides of the sort-merge join are shuffled and sorted by `product_id`; the broadcast variant ships the small side to every task and avoids shuffling the large side.


## 5. Partition pruning on `days(event_time)` (Iceberg metadata)

`lake.silver.events` is partitioned by the hidden transform `days(event_time)`: the query below filters on `event_time` only; Iceberg maps it to partition values and skips whole files.

```json
{
  "metadata": {
    "files_total": 459,
    "records_total": 109950743,
    "files_2019_10_15": 8,
    "records_2019_10_15": 1542225,
    "snapshots": 2,
    "partitions": 61
  },
  "scan_one_day": {
    "sql": "SELECT count(*) AS n FROM lake.silver.events WHERE event_time >= TIMESTAMP'2019-10-15 00:00:00' AND event_time < TIMESTAMP'2019-10-15 23:59:59.999999'",
    "rows": 1542225,
    "resultDataFiles": 8,
    "skippedDataFiles": 222,
    "totalDataFileSize": 82203273,
    "scannedDataManifests": 1,
    "numOutputRows": 1542225
  },
  "scan_whole_table": {
    "sql": "SELECT count(*) AS n FROM lake.silver.events",
    "rows": 109950743,
    "resultDataFiles": 459,
    "skippedDataFiles": 0,
    "totalDataFileSize": 5787975917,
    "scannedDataManifests": 2,
    "numOutputRows": 109950743
  }
}
```

Plan of the one-day query (the `BatchScan` node shows the pushed `event_time` filters):

```
== Physical Plan ==
AdaptiveSparkPlan (7)
+- HashAggregate (6)
   +- Exchange (5)
      +- HashAggregate (4)
         +- Project (3)
            +- Filter (2)
               +- BatchScan lake.silver.events (1)


(1) BatchScan lake.silver.events
Output [1]: [event_time#1099]
lake.silver.events (branch=null) [filters=event_time IS NOT NULL, event_time >= 1571097600000000, event_time < 1571183999999999, groupedBy=]

(2) Filter
Input [1]: [event_time#1099]
Condition : (event_time#1099 < 2019-10-15 23:59:59.999999)

(3) Project
Output: []
Input [1]: [event_time#1099]

(4) HashAggregate
Input: []
Keys: []
Functions [1]: [partial_count(1)]
Aggregate Attributes [1]: [count#1125L]
Results [1]: [count#1126L]

(5) Exchange
Input [1]: [count#1126L]
Arguments: SinglePartition, ENSURE_REQUIREMENTS, [plan_id=1872]

(6) HashAggregate
Input [1]: [count#1126L]
Keys: []
Functions [1]: [count(1)]
Aggregate Attributes [1]: [count(1)#1117L]
Results [1]: [count(1)#1117L AS n#1097L]

(7) AdaptiveSparkPlan
Output [1]: [n#1097L]
Arguments: isFinalPlan=false
```


## 6. Cache: three repeated actions, cached vs not (S10 October)

| variant | action 1 (s) | action 2 (s) | action 3 (s) |
|---|---|---|---|
| not cached | 1.65 | 1.42 | 1.19 |
| cache() then count | 3.35 | 0.14 | 0.2 |

Without `cache()` every action re-reads Silver and recomputes the aggregation; with it only the first action pays (it also materialises the cache). Single measurements, usage evidence only.


## 7. Iceberg features (lake.scratch.* only)


### 7.1 Snapshots of the real Silver table (read-only)

```sql
SELECT snapshot_id, committed_at, operation, summary['total-records'], ... FROM lake.silver.events.snapshots
```

| snapshot_id | committed_at | operation | total_records | added_records |
|---|---|---|---|---|
| 4022370515989149304 | 2026-11-30 07:38:52.726000 | overwrite | 42448764 | 42448764 |
| 1322620640210229517 | 2026-11-30 08:47:10.305000 | overwrite | 109950743 | 67501979 |


### 7.2 Time travel on `lake.scratch.tt_demo`

```sql
SELECT count(*) FROM lake.scratch.tt_demo                      -- 5
SELECT count(*) FROM lake.scratch.tt_demo VERSION AS OF 3076207895252913781  -- 3
```

| snapshot_id | operation | total_records |
|---|---|---|
| 3076207895252913781 | append | 3 |
| 6747417968481760323 | append | 5 |


### 7.3 Schema evolution (`ADD COLUMN`, metadata-only)

```sql
ALTER TABLE lake.scratch.tt_demo ADD COLUMN score DOUBLE
```

| id | label | score |
|---|---|---|
| 1 | a | None |
| 2 | b | None |
| 3 | c | None |
| 4 | d | None |
| 5 | e | None |
| 6 | f | 0.5 |

Old rows read `score = NULL` (no rewrite); the first snapshot still returns 3 rows.


### 7.4 Partition-spec evolution on `lake.scratch.part_demo`

```sql
ALTER TABLE lake.scratch.part_demo ADD PARTITION FIELD bucket(4, id)
```

Data files keep the spec they were written with (`spec_id` 0 = `days(ts)` only, 1 = `days(ts), bucket(4,id)`); no old file was rewritten:

| spec_id | partition | record_count |
|---|---|---|
| 0 | Row(ts_day=datetime.date(2019, 10, 1), id_bucket_4=None) | 1 |
| 0 | Row(ts_day=datetime.date(2019, 10, 2), id_bucket_4=None) | 1 |
| 1 | Row(ts_day=datetime.date(2019, 10, 3), id_bucket_4=2) | 1 |
| 1 | Row(ts_day=datetime.date(2019, 10, 3), id_bucket_4=3) | 1 |

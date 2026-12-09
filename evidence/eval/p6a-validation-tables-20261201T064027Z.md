# P6-A validation tables (generated from evidence/eval/eval-20261201T064027Z.json)

Validation split only (sessions starting Nov 1-7), config `2026-11-29-hypothesis`, 28343 points in 6408 sessions; 95% bootstrap CI over sessions (200 resamples, seed 42).

## All points: HitRate / NDCG / MRR at K = 5, 10, 20

| system | HR@5 | HR@10 | HR@20 | NDCG@5 | NDCG@10 | NDCG@20 | MRR@10 |
|---|---|---|---|---|---|---|---|
| popularity | 0.0295 | 0.0523 | 0.0766 | 0.0175 | 0.0248 | 0.0308 | 0.0165 |
| popularity_session | 0.1336 | 0.2009 | 0.2848 | 0.0863 | 0.1081 | 0.1292 | 0.0798 |
| als | 0.0671 | 0.0991 | 0.1431 | 0.0444 | 0.0547 | 0.0658 | 0.0411 |
| als_session | 0.0878 | 0.1266 | 0.1672 | 0.0583 | 0.0709 | 0.0811 | 0.0538 |
| als_session_expansion | 0.1049 | 0.1873 | 0.2925 | 0.0659 | 0.0922 | 0.1187 | 0.0638 |

## K = 10 with 95% CI per segment

| system | segment | n points | n sessions | HitRate@10 | NDCG@10 | MRR@10 |
|---|---|---|---|---|---|---|
| popularity | all | 28343 | 6408 | 0.0523 [0.0469, 0.0564] | 0.0248 [0.0226, 0.0268] | 0.0165 [0.0149, 0.0186] |
| popularity | category_shift | 18843 | 4301 | 0.0325 [0.0285, 0.0365] | 0.0156 [0.0134, 0.0180] | 0.0105 [0.0090, 0.0122] |
| popularity | same_category | 9500 | 2316 | 0.0915 [0.0821, 0.1011] | 0.0431 [0.0373, 0.0487] | 0.0284 [0.0252, 0.0322] |
| popularity | purchase_points | 607 | 537 | 0.1977 [0.1696, 0.2320] | 0.1004 [0.0837, 0.1202] | 0.0712 [0.0544, 0.0916] |
| popularity_session | all | 28343 | 6408 | 0.2009 [0.1936, 0.2099] | 0.1081 [0.1033, 0.1126] | 0.0798 [0.0759, 0.0841] |
| popularity_session | category_shift | 18843 | 4301 | 0.2042 [0.1957, 0.2139] | 0.1121 [0.1062, 0.1173] | 0.0841 [0.0787, 0.0893] |
| popularity_session | same_category | 9500 | 2316 | 0.1944 [0.1823, 0.2104] | 0.1001 [0.0934, 0.1080] | 0.0714 [0.0654, 0.0770] |
| popularity_session | purchase_points | 607 | 537 | 0.4168 [0.3799, 0.4626] | 0.2448 [0.2164, 0.2680] | 0.1921 [0.1669, 0.2187] |
| als | all | 28343 | 6408 | 0.0991 [0.0935, 0.1057] | 0.0547 [0.0512, 0.0584] | 0.0411 [0.0381, 0.0438] |
| als | category_shift | 18843 | 4301 | 0.0338 [0.0297, 0.0380] | 0.0182 [0.0160, 0.0205] | 0.0135 [0.0113, 0.0160] |
| als | same_category | 9500 | 2316 | 0.2288 [0.2127, 0.2445] | 0.1270 [0.1182, 0.1357] | 0.0960 [0.0873, 0.1042] |
| als | purchase_points | 607 | 537 | 0.2867 [0.2540, 0.3282] | 0.1631 [0.1375, 0.1889] | 0.1255 [0.1030, 0.1468] |
| als_session | all | 28343 | 6408 | 0.1266 [0.1207, 0.1338] | 0.0709 [0.0664, 0.0752] | 0.0538 [0.0502, 0.0581] |
| als_session | category_shift | 18843 | 4301 | 0.0601 [0.0532, 0.0662] | 0.0334 [0.0293, 0.0367] | 0.0252 [0.0222, 0.0282] |
| als_session | same_category | 9500 | 2316 | 0.2585 [0.2405, 0.2744] | 0.1452 [0.1356, 0.1549] | 0.1106 [0.1018, 0.1193] |
| als_session | purchase_points | 607 | 537 | 0.3476 [0.3086, 0.3820] | 0.2091 [0.1819, 0.2426] | 0.1661 [0.1435, 0.1884] |
| als_session_expansion | all | 28343 | 6408 | 0.1873 [0.1800, 0.1967] | 0.0922 [0.0873, 0.0964] | 0.0638 [0.0600, 0.0673] |
| als_session_expansion | category_shift | 18843 | 4301 | 0.1494 [0.1408, 0.1590] | 0.0647 [0.0605, 0.0691] | 0.0399 [0.0365, 0.0437] |
| als_session_expansion | same_category | 9500 | 2316 | 0.2625 [0.2472, 0.2796] | 0.1467 [0.1371, 0.1557] | 0.1114 [0.1014, 0.1198] |
| als_session_expansion | purchase_points | 607 | 537 | 0.4201 [0.3800, 0.4721] | 0.2353 [0.2055, 0.2633] | 0.1789 [0.1534, 0.2020] |

## Candidate-pool ceiling (share of targets that are in the scored pool at all; upper bound of every HitRate)

| system | all | category_shift | same_category | purchase_points |
|---|---|---|---|---|
| popularity | 0.2305 | 0.1561 | 0.3781 | 0.4778 |
| popularity_session | 0.4111 | 0.3724 | 0.4880 | 0.6689 |
| als | 0.2093 | 0.0882 | 0.4496 | 0.4679 |
| als_session | 0.2093 | 0.0882 | 0.4496 | 0.4679 |
| als_session_expansion | 0.3948 | 0.3382 | 0.5069 | 0.6722 |

## Catalog coverage (distinct items in any Top-10 / items in product_stats)

| system | distinct items | coverage |
|---|---|---|
| popularity | 10 | 0.0001 |
| popularity_session | 3498 | 0.0302 |
| als | 992 | 0.0086 |
| als_session | 1305 | 0.0113 |
| als_session_expansion | 3068 | 0.0265 |

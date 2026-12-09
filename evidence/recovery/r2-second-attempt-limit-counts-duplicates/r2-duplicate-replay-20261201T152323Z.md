# r2-duplicate-replay - run 20261201T152323Z

Replay the same 50000 events twice within the watermark horizon (state must not change), then advance the watermark with newer events (export day 10) and replay the same events a third time (they must be dropped as late).

- started 2026-12-01T15:23:23.718337+00:00, finished 2026-12-01T15:28:15.793928+00:00
- commit `cef684973b70` (worktree dirty: True); keyspace `ecommerce_fixture`
- host free memory MB before / min / after: 1882 / 1792 / 1819
- **Claim tested:** A duplicate replay inside the watermark leaves the state unchanged (dedup by event_id); after the watermark advanced, a third replay of the old events is dropped as late.
- **Verdict (what was measured):** DIFFERENCE: pass1 equal=False, pass2 equal=True (sum 50000 vs 25000), pass3 equal=True

## Timeline

- `2026-12-01T15:25:08.647391+00:00` pass 1: first replay, every event sent twice back to back (--duplicate-fraction 1.0)
- `2026-12-01T15:26:05.856644+00:00` pass 2: the same events again (inside the watermark horizon)
- `2026-12-01T15:26:52.620341+00:00` advance the watermark with newer events {"segment": "20000@10-10"}
- `2026-12-01T15:27:25.047121+00:00` pass 3: the same first events again (now behind the watermark)

## Results

```json
{
  "events": 50000,
  "later_day": 10,
  "later_events": 20000,
  "phases": [
    {
      "phase": "pass1_first_replay_each_event_sent_twice",
      "input_rows": 50000,
      "rows_dropped_by_watermark": 0,
      "state_rows_last": 4369,
      "watermark_last": "2019-11-01T05:59:38.000Z"
    },
    {
      "phase": "pass2_duplicate_within_watermark",
      "input_rows": 50000,
      "rows_dropped_by_watermark": 23816,
      "state_rows_last": 3634,
      "watermark_last": "2019-11-01T09:13:26.000Z"
    },
    {
      "phase": "advance_watermark_newer_events",
      "input_rows": 20000,
      "rows_dropped_by_watermark": 0,
      "state_rows_last": 3843,
      "watermark_last": "2019-11-10T04:42:40.000Z"
    },
    {
      "phase": "pass3_duplicate_after_watermark",
      "input_rows": 50000,
      "rows_dropped_by_watermark": 50000,
      "state_rows_last": 3843,
      "watermark_last": "2019-11-10T04:42:40.000Z"
    }
  ],
  "after_pass1_vs_ground_truth": {
    "segments": "50000",
    "keyspace": "ecommerce_fixture",
    "ground_truth": {
      "events_sent": 50000,
      "invalid": 0,
      "duplicate_event_ids": 0,
      "accepted": 50000,
      "invalid_by_reason": {}
    },
    "expected_rows": 17031,
    "actual_rows": 8448,
    "expected_event_count_sum": 50000,
    "actual_event_count_sum": 25000,
    "missing_keys": 8583,
    "extra_keys": 0,
    "raw_score_mismatches": 91,
    "event_count_mismatches": 91,
    "equal": false,
    "samples": {
      "missing": [
        "394300322|b5eb0da9-e56b-45a9-9dd4-baf136625e8b|appliances.kitchen.refrigerators|2019-11-01T09:00:00+00:00",
        "394300322|e004b775-44a9-4f5e-851a-6d3bb59e738a|appliances.kitchen.refrigerators|2019-11-01T09:00:00+00:00",
        "416275754|f26b4b0c-4fc6-4c1a-8600-539cbcdee7dc|auto.accessories.player|2019-11-01T06:30:00+00:00",
        "440282726|bc4b8799-257f-4314-8859-d9781a0f782d|cid:2053013564918072245|2019-11-01T06:30:00+00:00",
        "440494908|4859bd90-49d3-48b9-9b22-117a997bb60a|cid:2110937189394154243|2019-11-01T08:00:00+00:00"
      ],
      "extra": [],
      "raw_score": [
        {
          "key": "440282726|bc4b8799-257f-4314-8859-d9781a0f782d|cid:2053013564918072245|2019-11-01T06:00:00+00:00",
          "expected": 3.0,
          "actual": 1.0
        },
        {
          "key": "506312060|a9bb4447-445b-456c-9263-54bb9b7650dc|electronics.smartphone|2019-11-01T06:00:00+00:00",
          "expected": 2.0,
          "actual": 1.0
        },
        {
          "key": "512402227|8593c935-9542-4ec3-9192-cc2f795583fb|cid:2053013558031024687|2019-11-01T06:00:00+00:00",
          "expected": 3.0,
          "actual": 2.0
        },
        {
          "key": "512532578|93150c2f-fcfe-4c5a-b32f-4fc3d7460b62|cid:2053013553559896355|2019-11-01T06:00:00+00:00",
          "expected": 3.0,
          "actual": 1.0
        },
        {
          "key": "512705682|0a57a46e-c34e-428a-8042-096c76fefe41|electronics.smartphone|2019-11-01T06:00:00+00:00",
          "expected": 10.0,
          "actual": 1.0
        }
      ],
      "event_count": [
        {
          "key": "440282726|bc4b8799-257f-4314-8859-d9781a0f782d|cid:2053013564918072245|2019-11-01T06:00:00+00:00",
          "expected": 3,
          "actual": 1
        },
        {
          "key": "506312060|a9bb4447-445b-456c-9263-54bb9b7650dc|electronics.smartphone|2019-11-01T06:00:00+00:00",
          "expected": 2,
          "actual": 1
        },
        {
          "key": "512402227|8593c935-9542-4ec3-9192-cc2f795583fb|cid:2053013558031024687|2019-11-01T06:00:00+00:00",
          "expected": 3,
          "actual": 2
        },
        {
          "key": "512532578|93150c2f-fcfe-4c5a-b32f-4fc3d7460b62|cid:2053013553559896355|2019-11-01T06:00:00+00:00",
          "expected": 3,
          "actual": 1
        },
        {
          "key": "512705682|0a57a46e-c34e-428a-8042-096c76fefe41|electronics.smartphone|2019-11-01T06:00:00+00:00",
          "expected": 10,
          "actual": 1
        }
      ]
    }
  },
  "after_pass2_vs_ground_truth_of_single_run": {
    "segments": "50000",
    "keyspace": "ecommerce_fixture",
    "ground_truth": {
      "events_sent": 50000,
      "invalid": 0,
      "duplicate_event_ids": 0,
      "accepted": 50000,
      "invalid_by_reason": {}
    },
    "expected_rows": 17031,
    "actual_rows": 17031,
    "expected_event_count_sum": 50000,
    "actual_event_count_sum": 50000,
    "missing_keys": 0,
    "extra_keys": 0,
    "raw_score_mismatches": 0,
    "event_count_mismatches": 0,
    "equal": true,
    "samples": {
      "missing": [],
      "extra": [],
      "raw_score": [],
      "event_count": []
    }
  },
  "after_pass3_vs_ground_truth_first_plus_newer": {
    "segments": "50000,20000@10-10",
    "keyspace": "ecommerce_fixture",
    "ground_truth": {
      "events_sent": 70000,
      "invalid": 0,
      "duplicate_event_ids": 0,
      "accepted": 70000,
      "invalid_by_reason": {}
    },
    "expected_rows": 23434,
    "actual_rows": 23434,
    "expected_event_count_sum": 70000,
    "actual_event_count_sum": 70000,
    "missing_keys": 0,
    "extra_keys": 0,
    "raw_score_mismatches": 0,
    "event_count_mismatches": 0,
    "equal": true,
    "samples": {
      "missing": [],
      "extra": [],
      "raw_score": [],
      "event_count": []
    }
  },
  "state_unchanged_by_duplicate_within_watermark": false
}
```

## Notes

- Duplicates inside the watermark are removed by `dropDuplicatesWithinWatermark(event_id)`; rows behind the watermark are dropped by the window/watermark rule, not by dedup. Counts are exactly those in `phases`.
- Pass 1 sends every event twice back to back (`--duplicate-fraction 1.0`), so its duplicates are inside the horizon: they test the event_id dedup directly (input rows = 2x events, table = single-run ground truth).
- Pass 2 re-sends 50,000 events whose event time spans several hours, but the watermark is only 10 min behind the newest event: re-sent rows older than the watermark are counted by the late-row counter (`rows_dropped_by_watermark`), the rest (input - dropped, derived, not separately measured) is inside the horizon and removed by dedup.
- The ground truth for pass 3 is the first events plus the newer events (the old duplicates must not be counted twice).

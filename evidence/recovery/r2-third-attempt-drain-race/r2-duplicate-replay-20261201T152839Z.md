# r2-duplicate-replay - run 20261201T152839Z

Replay the same 50000 events twice within the watermark horizon (state must not change), then advance the watermark with newer events (export day 10) and replay the same events a third time (they must be dropped as late).

- started 2026-12-01T15:28:39.201337+00:00, finished 2026-12-01T15:33:12.223734+00:00
- commit `cef684973b70` (worktree dirty: True); keyspace `ecommerce_fixture`
- host free memory MB before / min / after: 1960 / 1863 / 3935
- **Claim tested:** A duplicate replay inside the watermark leaves the state unchanged (dedup by event_id); after the watermark advanced, a third replay of the old events is dropped as late.
- **Verdict (what was measured):** DIFFERENCE: pass1 equal=False, pass2 equal=True (sum 50000 vs 0), pass3 equal=True

## Timeline

- `2026-12-01T15:30:24.588867+00:00` pass 1: first replay, every event sent twice back to back (--duplicate-fraction 1.0)
- `2026-12-01T15:30:45.238624+00:00` pass 2: the same events again (inside the watermark horizon)
- `2026-12-01T15:31:48.691428+00:00` advance the watermark with newer events {"segment": "20000@10-10"}
- `2026-12-01T15:32:20.963374+00:00` pass 3: the same first events again (now behind the watermark)

## Results

```json
{
  "events": 50000,
  "later_day": 10,
  "later_events": 20000,
  "phases": [
    {
      "phase": "pass2_duplicate_within_watermark",
      "input_rows": 127378,
      "rows_dropped_by_watermark": 0,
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
    "actual_rows": 0,
    "expected_event_count_sum": 50000,
    "actual_event_count_sum": 0,
    "missing_keys": 17031,
    "extra_keys": 0,
    "raw_score_mismatches": 0,
    "event_count_mismatches": 0,
    "equal": false,
    "samples": {
      "missing": [
        "356520186|3e3403b6-2a19-4a1d-aef2-ee4dce0dc943|auto.accessories.compressor|2019-11-01T03:30:00+00:00",
        "394300322|b5eb0da9-e56b-45a9-9dd4-baf136625e8b|appliances.kitchen.refrigerators|2019-11-01T09:00:00+00:00",
        "394300322|bb2a0549-0801-42b0-b34d-1801a2841bc0|cid:2053013563970159485|2019-11-01T03:00:00+00:00",
        "394300322|e004b775-44a9-4f5e-851a-6d3bb59e738a|appliances.kitchen.refrigerators|2019-11-01T09:00:00+00:00",
        "416275754|f26b4b0c-4fc6-4c1a-8600-539cbcdee7dc|auto.accessories.player|2019-11-01T06:30:00+00:00"
      ],
      "extra": [],
      "raw_score": [],
      "event_count": []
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

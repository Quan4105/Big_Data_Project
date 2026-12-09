# r4-kafka-outage-api - run 20261201T151138Z

Stop Kafka; POST /events must answer 503 within 2.5 s (no hang, no 202); restart Kafka; the API accepts events again without restarting the API.

- started 2026-12-01T15:11:38.384205+00:00, finished 2026-12-01T15:13:38.666413+00:00
- commit `cef684973b70` (worktree dirty: True); keyspace `ecommerce_fixture`
- host free memory MB before / min / after: 1516 / 1144 / 2322
- **Claim tested:** With Kafka down POST /events returns 503 within 2.5 s; after Kafka is back it is accepted again without restarting the API.
- **Verdict (what was measured):** DIFFERENCE: statuses [503, 503, 503, 503, 503], max 7.351 s, recovered=True

## Timeline

- `2026-12-01T15:12:52.613637+00:00` baseline POST /events {"status": 202, "seconds": 0.198}
- `2026-12-01T15:12:55.892379+00:00` docker stop kafka
- `2026-12-01T15:13:31.397805+00:00` during outage {"health": 200, "recommendations_status": 200}
- `2026-12-01T15:13:32.562258+00:00` docker start kafka
- `2026-12-01T15:13:36.876269+00:00` first 202 after restart {"at": "2026-12-01T15:13:36.876269+00:00"}

## Results

```json
{
  "baseline": {
    "status": 202,
    "seconds": 0.198
  },
  "during_outage": [
    {
      "n": 1,
      "status": 503,
      "seconds": 2.328,
      "error_code": "KAFKA_UNAVAILABLE"
    },
    {
      "n": 2,
      "status": 503,
      "seconds": 7.351,
      "error_code": "KAFKA_UNAVAILABLE"
    },
    {
      "n": 3,
      "status": 503,
      "seconds": 6.678,
      "error_code": "KAFKA_UNAVAILABLE"
    },
    {
      "n": 4,
      "status": 503,
      "seconds": 7.331,
      "error_code": "KAFKA_UNAVAILABLE"
    },
    {
      "n": 5,
      "status": 503,
      "seconds": 6.705,
      "error_code": "KAFKA_UNAVAILABLE"
    }
  ],
  "max_seconds_during_outage": 7.351,
  "all_503": true,
  "within_2_5_s": false,
  "recommendations_during_outage": {
    "status": 200
  },
  "health_during_outage": {
    "status": 200
  },
  "restart_attempts": [
    {
      "status": 503,
      "seconds": 0.068,
      "t": "2026-12-01T15:13:32.630473+00:00"
    },
    {
      "status": 503,
      "seconds": 0.07,
      "t": "2026-12-01T15:13:34.698963+00:00"
    },
    {
      "status": 202,
      "seconds": 0.176,
      "t": "2026-12-01T15:13:36.876269+00:00"
    }
  ],
  "time_kafka_start_to_first_202_s": 4.3,
  "api_restarted": false,
  "ui_error_state_screenshot": "not captured by this script (needs a browser session); see the plan row"
}
```

## Notes

- Recommendations read from Cassandra, so they keep working while Kafka is down (status recorded).

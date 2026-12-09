# r4-kafka-outage-api - run 20261201T151415Z

Stop Kafka; POST /events must answer 503 within 2.5 s (no hang, no 202); restart Kafka; the API accepts events again without restarting the API.

- started 2026-12-01T15:14:15.995424+00:00, finished 2026-12-01T15:16:02.454564+00:00
- commit `cef684973b70` (worktree dirty: True); keyspace `ecommerce_fixture`
- host free memory MB before / min / after: 2317 / 2255 / 2334
- **Claim tested:** With Kafka down POST /events returns 503 within 2.5 s; after Kafka is back it is accepted again without restarting the API.
- **Verdict (what was measured):** 5 POSTs during the outage all answered 503, max 2.333 s; 202 again 4.5 s after Kafka was started, API not restarted

## Timeline

- `2026-12-01T15:15:34.990683+00:00` baseline POST /events {"status": 202, "seconds": 0.223}
- `2026-12-01T15:15:38.270868+00:00` docker stop kafka
- `2026-12-01T15:15:55.000709+00:00` during outage {"health": 200, "recommendations_status": 200}
- `2026-12-01T15:15:56.172157+00:00` docker start kafka
- `2026-12-01T15:16:00.686453+00:00` first 202 after restart {"at": "2026-12-01T15:16:00.686453+00:00"}

## Results

```json
{
  "baseline": {
    "status": 202,
    "seconds": 0.223
  },
  "during_outage": [
    {
      "n": 1,
      "status": 503,
      "seconds": 2.322,
      "error_code": "KAFKA_UNAVAILABLE"
    },
    {
      "n": 2,
      "status": 503,
      "seconds": 2.321,
      "error_code": "KAFKA_UNAVAILABLE"
    },
    {
      "n": 3,
      "status": 503,
      "seconds": 2.331,
      "error_code": "KAFKA_UNAVAILABLE"
    },
    {
      "n": 4,
      "status": 503,
      "seconds": 2.323,
      "error_code": "KAFKA_UNAVAILABLE"
    },
    {
      "n": 5,
      "status": 503,
      "seconds": 2.333,
      "error_code": "KAFKA_UNAVAILABLE"
    }
  ],
  "max_seconds_during_outage": 2.333,
  "all_503": true,
  "within_2_5_s": true,
  "recommendations_during_outage": {
    "status": 200
  },
  "health_during_outage": {
    "status": 200
  },
  "restart_attempts": [
    {
      "status": 503,
      "seconds": 2.322,
      "t": "2026-12-01T15:15:58.487074+00:00"
    },
    {
      "status": 202,
      "seconds": 0.194,
      "t": "2026-12-01T15:16:00.686453+00:00"
    }
  ],
  "time_kafka_start_to_first_202_s": 4.5,
  "api_restarted": false,
  "ui_error_state_screenshot": "not captured by this script (needs a browser session); see the plan row"
}
```

## Notes

- Recommendations read from Cassandra, so they keep working while Kafka is down (status recorded).

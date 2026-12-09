# r3-cassandra-outage - run 20261201T154442Z

Replay 150000 events at 2000/s; stop Cassandra for 60 s during the stream; observe the stream, then verify the final state against the ground truth. Container restart policy set to on-failure (docker update).

- started 2026-12-01T15:44:42.650257+00:00, finished 2026-12-01T15:50:19.017654+00:00
- commit `cef684973b70` (worktree dirty: True); keyspace `ecommerce_fixture`
- host free memory MB before / min / after: 1921 / 1874 / 2043
- **Claim tested:** After a 60 s Cassandra outage the stream recovers (restart on failure) and the final state equals the ground truth.
- **Verdict (what was measured):** final state equals the ground truth after the outage

## Timeline

- `2026-12-01T15:46:23.553280+00:00` restart policy set {"policy": "on-failure:20"}
- `2026-12-01T15:46:53.633917+00:00` docker stop cassandra {"completed_batches": 1}
- `2026-12-01T15:48:00.370922+00:00` docker start cassandra
- `2026-12-01T15:48:42.538010+00:00` cassandra healthy again {"at": "2026-12-01T15:48:42.537997+00:00"}
- `2026-12-01T15:49:20.664747+00:00` first completed batch after Cassandra is back {"at": "2026-12-01T15:49:15.300193+00:00"}
- `2026-12-01T15:49:45.678887+00:00` lag drained {"at": "2026-12-01T15:49:38.386182+00:00"}

## Results

```json
{
  "events": 150000,
  "rate": 2000,
  "outage_seconds_requested": 60,
  "outage_actual_s": 108.9,
  "container_state_changes": [
    {
      "t": "2026-12-01T15:47:01.223568+00:00",
      "state": "running 0 1"
    },
    {
      "t": "2026-12-01T15:47:39.010321+00:00",
      "state": "running 0 2"
    },
    {
      "t": "2026-12-01T15:48:44.027137+00:00",
      "state": "running 0 4"
    }
  ],
  "final_container_state_and_restart_count": "running 4",
  "stream_log_errors_sample": [
    "26/12/01 15:48:38 WARN ControlConnection: [s0] Error connecting to Node(endPoint=cassandra/172.18.0.5:9042, hostId=null, hashCode=1587506f), trying next node (ConnectionInitException: [s0|control|connecting...] Protocol initialization request, step 1 (OPTIONS): failed to send request (com.datastax.oss.driver.shaded.netty.channel.StacklessClosedChannelException))",
    "26/12/01 15:48:38 ERROR MicroBatchExecution: Query session_intent_replay [id = 3e0b695f-24dd-4ce0-9143-71c461e1e38b, runId = 81cdae07-3601-4c7d-aef0-7c4bd4953c98] terminated with error",
    "py4j.Py4JException: An exception was raised by the Python Proxy. Return Message: Traceback (most recent call last):",
    ": java.io.IOException: Failed to open native connection to Cassandra at {cassandra:9042} :: Could not reach any contact point, make sure you've provided valid addresses (showing first 1 nodes, use getAllErrors() for more): Node(endPoint=cassandra/172.18.0.5:9042, hostId=null, hashCode=1587506f): [com.datastax.oss.driver.api.core.connection.ConnectionInitException: [s0|control|connecting...] Protocol initialization request, step 1 (OPTIONS): failed to send request (com.datastax.oss.driver.shaded.netty.channel.StacklessClosedChannelException)]",
    "Caused by: com.datastax.oss.driver.api.core.AllNodesFailedException: Could not reach any contact point, make sure you've provided valid addresses (showing first 1 nodes, use getAllErrors() for more): Node(endPoint=cassandra/172.18.0.5:9042, hostId=null, hashCode=1587506f): [com.datastax.oss.driver.api.core.connection.ConnectionInitException: [s0|control|connecting...] Protocol initialization request, step 1 (OPTIONS): failed to send request (com.datastax.oss.driver.shaded.netty.channel.StacklessClosedChannelException)]",
    "\tat com.datastax.oss.driver.api.core.AllNodesFailedException.copy(AllNodesFailedException.java:143)",
    "\tSuppressed: com.datastax.oss.driver.api.core.connection.ConnectionInitException: [s0|control|connecting...] Protocol initialization request, step 1 (OPTIONS): failed to send request (com.datastax.oss.driver.shaded.netty.channel.StacklessClosedChannelException)",
    "\t\tSuppressed: com.datastax.oss.driver.shaded.netty.channel.AbstractChannel$AnnotatedConnectException: Connection refused: cassandra/172.18.0.5:9042"
  ],
  "time_cassandra_healthy_to_first_batch_s": 32.8,
  "time_cassandra_healthy_to_lag_zero_s": 55.8,
  "comparison": {
    "segments": "150000",
    "keyspace": "ecommerce_fixture",
    "ground_truth": {
      "events_sent": 150000,
      "invalid": 0,
      "duplicate_event_ids": 0,
      "accepted": 150000,
      "invalid_by_reason": {}
    },
    "expected_rows": 48554,
    "actual_rows": 48554,
    "expected_event_count_sum": 150000,
    "actual_event_count_sum": 150000,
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
  }
}
```

## Notes

- Whether the stream fails fast or retries inside the connector is shown by `container_state_changes` and `stream_log_errors_sample`; this is one outage of one length.

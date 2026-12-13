# Final: 5,000 events/s and recovery from a failure

**Owner:** Yuvraj, with help from each layer owner
**Measured on:** 13 December 2026, on one laptop. All times are in UTC.

## Result

| Target | Needed | Measured | Result |
|---|---|---|---|
| Speed for 10 minutes | 5,000 events/s | Above 5,400 events/s in all 11 readings | Pass |
| Delay from event to live update (p95) | Under 3,000 ms | 1,079.9 ms at most | Pass |
| AI scoring time (p95) | Under 500 ms | 81.0 ms at most | Pass |
| Stop one Kafka broker | No data lost | 835,385 produced, 835,385 processed | Pass |
| Docker memory at 5x load | Under 75% | 64% of the 11.54 GB given to Docker | Pass |
| Waiting events (lag), our own target | Under 10,000 | 10 of 11 readings were under. One was 17,754 | Partly met |

The portal marked this step as **Proved live**.

## Test 1: 5x load for 10 minutes

```bash
curl -s -X POST localhost:8001/control/surge -H 'content-type: application/json' -d '{"factor":5}'
```

We read the metrics once a minute.

| Time | `sim_eps` | `kafka_eps` | `stream_eps` | `lag` | `e2e_p95_ms` | `ai_p95_ms` |
|---|---|---|---|---|---|---|
| 03:21:41 | 5,588.3 | 5,494.4 | 5,482.5 | 17,754 | 1,079.9 | 80.0 |
| 03:22:41 | 5,546.8 | 5,494.0 | 5,551.0 | 6,915 | 996.1 | 80.3 |
| 03:23:41 | 5,542.3 | 5,624.6 | 5,567.0 | 8,584 | 996.1 | 77.8 |
| 03:24:41 | 5,591.8 | 5,509.8 | 5,558.7 | 7,917 | 875.6 | 77.8 |
| 03:25:41 | 5,501.9 | 5,567.7 | 5,552.3 | 7,570 | 981.2 | 78.9 |
| 03:26:41 | 5,583.4 | 5,601.4 | 5,576.8 | 6,825 | 993.9 | 81.0 |
| 03:27:41 | 5,542.1 | 5,402.6 | 5,587.0 | 8,655 | 1,005.4 | 78.5 |
| 03:28:41 | 5,513.9 | 5,548.7 | 5,582.3 | 9,101 | 986.1 | 79.5 |
| 03:29:41 | 5,535.9 | 5,576.0 | 5,580.0 | 7,812 | 927.3 | 78.9 |
| 03:30:41 | 5,494.3 | 5,607.2 | 5,584.5 | 7,450 | 959.6 | 79.9 |
| 03:31:41 | 6,093.1 | 5,595.3 | 5,607.0 | 9,642 | 974.5 | 79.9 |

The lag was high in the first reading and normal again one minute later. We also saw short jumps like this at other times at 5x load. The delay stayed under 1.1 seconds in all 11 readings.

## Test 2: Stop a Kafka broker at 5x load

```bash
bash scripts/chaos_kill_broker.sh kafka3
```

```
[03:39:26] Pre-check: all brokers serving
[03:39:34] Stopping kafka3 (sp-kafka3)
[03:39:49] Broker down: verifying every partition still has a leader and ISR >= 2
[03:39:57] Holding kafka3 down for 60s
[03:41:02] Restarting kafka3
[03:41:16] kafka3 back, ISR fully restored
[03:41:16] Draining for 30s
[03:41:47] delta_produced=734320 delta_processed=737990
[03:41:47] PASS: no data lost while kafka3 was down
```

| Check | Value |
|---|---|
| Broker stopped | `kafka3` |
| Time down | About 88 seconds |
| Partitions without a leader while it was down | 0 of 17 |
| Partitions with fewer than 2 copies in sync | 0 of 17 |
| Time to be fully back after restart | About 14 seconds |
| Events the simulator failed to deliver | 0 |

**How we got the exact count:** the script counts while data is still moving, so its two numbers are not equal. We also paused the simulator for 20 seconds before and after the test. This let every event finish before we counted.

| Produced | Processed | Lost |
|---|---|---|
| 835,385 | 835,385 | 0 |

## Test 3: Bad data

```bash
curl -s -X POST localhost:8001/control/inject-bad -H 'content-type: application/json' -d '{"count":5}'
```

| Time | What happened |
|---|---|
| 02:02:38 | We sent 5 broken records |
| 02:03:02 | All 5 arrived in the `dead_letter` topic with the reason `JSON_PARSE_ERROR` |

The Spark job did not stop. It kept running after this test.

## Test 4: Restart the Spark job

Spark was started again at 01:14:24. All 5 queries came back with the same query IDs as before, so they continued from their saved checkpoints.

We did not run a separate check for double counting after this restart.

## Test 5: Memory at 5x load

We measured this at 03:55 with `docker stats`.

| Service | Memory |
|---|---|
| Spark streaming | 3.11 GB |
| 3 Kafka brokers | 2.99 GB |
| AI scorer | 0.41 GB |
| All other StreamPulse services | 0.88 GB |
| **Total** | **7.39 GB of 11.54 GB (64%)** |

## Go back to normal

```bash
bash scripts/reset_demo.sh
```

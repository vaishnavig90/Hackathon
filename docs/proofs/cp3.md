# Checkpoint 3: The full loop is live (L4 + L6 + L7)

**Owners:** the whole team
**Measured on:** 13 December 2026. All times are in UTC.

## Result

| Check | Result |
|---|---|
| 1,000 events/s from start to end for 5 minutes | Pass, about 2,200 events/s |
| The AI scores live viewers and lowers the bitrate when needed | Pass |
| A fault in Pune opens an alert, and viewers can be moved | Pass, see the notes below |
| "Up next" is ranked again using the last 15 minutes | Pass |
| Daily tables are built and all quality checks pass | Pass, 8 of 8 |

The portal marked this checkpoint as **Proved live**.

## Steady load for 5 minutes

We ran the simulator at 2x load.

| Metric | 03:11:59 | 03:17:11 |
|---|---|---|
| `kafka_eps` | 2,234.0 | 2,274.2 |
| `stream_eps` | 2,173.5 | 2,268.0 |
| `lag` | 12,353 | 2,927 |
| `e2e_p95_ms` | 1,054.0 | 1,060.0 |
| `ai_p95_ms` | 71.7 | 60.1 |
| `produced_total` | 2,530,025 | 3,217,589 |
| `processed_total` | 22,628,478 | 23,316,519 |

In these 312 seconds, 687,564 events were produced and 688,041 were processed.

The lag went down because we fixed a setting at 03:16. The AI scorer was saving its position in Kafka only every 5 seconds, so it looked further behind than it was. It now saves every 500 ms.

`produced_total` was reset during earlier demos and `processed_total` was not. Compare the change in each number, not the totals.

## Alert and traffic switch

We made server `PUN-01` buffer and left the fault on.

| Time | What happened | Buffering on `PUN-01` |
|---|---|---|
| 01:21:34 | Fault started | |
| 01:21:48 | Alert opened and suggested `AHM-01` | 2.41% |
| 01:22:09 | First switch moved 2,910 viewers to `AHM-01` | |
| 01:22:19 | Second switch moved 1,107 viewers to `AHM-01` | |
| 01:26:14 | Alert closed | 1.30% |

- The alert opened about 14 seconds after the fault started.
- An alert opens for the server and also for its city, so the Pune fault shows two alerts.
- The fault was still on, so some viewers who stayed on `PUN-01` kept buffering. The alert opened again at 01:28:14 with 2.29%. The full fix is to move viewers away and also repair the server.

## AI actions

These counts are from 03:16 to 03:56, after the scorer was restarted.

| Metric | Value |
|---|---|
| Times the AI lowered the bitrate | 9,745 |
| Viewers whose risk went down again after that | 6,213 |
| Viewers at risk at 03:56 | 147 |

## Up next

```bash
curl -s localhost:8002/rerank/U-00001
```

The list for demo user `U-00001` comes with a reason for each title. Two examples:

| Title | Reason shown |
|---|---|
| A Burning Night in Jaipur | Because you opened Sports titles in the last 15 min |
| The Brave Orbit | Because you've been exploring English titles in the last 15 min |

## Daily batch job

```bash
docker compose -f infra/docker-compose.yml --profile batch run --rm batch
```

| Metric | Value |
|---|---|
| Finished at | 02:17:26 |
| Raw events read | 12,686,999 |
| Clean rows (Silver) | 12,686,999 |
| Gold rows: watch time | 11,144 |
| Gold rows: server quality | 10 |
| Run time | 166 seconds |
| Quality checks | 8 of 8 passed |

The 8 checks are:

1. There is input data.
2. No required value is empty.
3. Every bitrate is a valid value.
4. Every buffering time is between 0 and 10,000 ms.
5. There are no duplicate rows.
6. Every event belongs to the correct day.
7. The watch time table has rows.
8. The server quality table has rows.

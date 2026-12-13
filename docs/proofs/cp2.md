# Checkpoint 2: Events reach the hot store (L3 + L5)

**Owners:** Surabhi (Spark and Redis), Atharv (recommendations), Rohit (control room)
**Measured on:** 13 December 2026, 03:55 UTC, at 5x load

## Result

| Check | Result |
|---|---|
| The two live quality queries run with separate checkpoints | Pass |
| Live numbers in Redis keep updating | Pass |
| The web app gets updates over WebSocket | Pass, 1 live client connected |
| Recommendations are in Redis, including demo user `U-00001` | Pass |
| The "who may leave" model was trained offline | Pass |

The portal marked this checkpoint as **Proved live**.

## Spark queries

Each query starts a new batch every 2 seconds. These numbers are from one batch of each query.

| Query | Events in the batch | Incoming events/s | Batch time | Checkpoint folder |
|---|---|---|---|---|
| `q_qoe_cdn_city` | 9,855 | 4,925.0 | 702 ms | `/data/checkpoints/q_qoe_cdn_city` |
| `q_viewers_content` | 9,855 | 4,927.5 | 550 ms | `/data/checkpoints/q_viewers_content` |

Both batches finished well before the next one was due.

## Live numbers in Redis

```bash
docker exec sp-redis redis-cli GET snap:qoe:cdn
```

We read the same server twice, a few seconds apart. The count went up, so the data is live.

| Read | Server | Viewers | Buffering | Heartbeats in this minute |
|---|---|---|---|---|
| 1 | `AHM-01` | 3,169 | 0.26% | 16,473 |
| 2 | `AHM-01` | 3,169 | 0.27% | 17,827 |

The live match `MATCH-FINAL-001` had 42,994 viewers at this time.

## System metrics

| Metric | Value |
|---|---|
| `stream_eps` | 5,443.3 |
| `lag` | 8,876 |
| `hot_writes_ps` | 11,757 |
| `processed_total` | 35,836,990 |

`hot_writes_ps` counts all Redis commands per second, both reads and writes.

## AI models

| Model | Details |
|---|---|
| Recommendations (ALS) | 50 titles for each of the 10,000 most active users |
| Who may leave (LightGBM) | Trained on 219,061 rows and tested on 59,121 rows. AUC is 0.71 |

Both models were trained on simulated data.

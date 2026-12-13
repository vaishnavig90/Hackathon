# Checkpoint 1: Ingestion is live (L1 + L2)

**Owners:** Vaishnavi (simulator and Kafka), Yuvraj (metrics, beacon and architecture)
**Measured on:** 13 December 2026. All times are in UTC.

## Result

| Check | Result |
|---|---|
| 3 Kafka brokers are healthy, with no ZooKeeper | Pass |
| 6 topics exist, each with 3 copies and `min.insync.replicas=2` | Pass |
| Simulator sends at least 100 events/s for 1 minute | Pass, about 1,100 events/s |
| Live metrics reach the Saarthi portal | Pass, shown as "Receiving telemetry" |
| Architecture diagram is ready | Pass, see [architecture.png](../architecture.png) |

The portal marked this checkpoint as **Proved live**.

## Brokers and topics

```bash
docker compose -f infra/docker-compose.yml ps
docker exec sp-kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092 --describe
```

`sp-kafka1`, `sp-kafka2` and `sp-kafka3` were all healthy. No partition was missing a copy.

| Topic | Partitions | Copies | min.insync.replicas | All 3 copies in sync |
|---|---|---|---|---|
| `player_heartbeat` | 6 | 3 | 2 | Yes |
| `engagement_event` | 3 | 3 | 2 | Yes |
| `qoe_alerts` | 3 | 3 | 2 | Yes |
| `player_actions` | 3 | 3 | 2 | Yes |
| `cdn_commands` | 1 | 3 | 2 | Yes |
| `dead_letter` | 1 | 3 | 2 | Yes |

## Speed at normal load

```bash
curl -s localhost:8003/metrics
```

| Metric | 02:55:20 | 03:06:35 |
|---|---|---|
| `sim_eps` | 1,115.8 | 1,137.3 |
| `kafka_eps` | 1,103.4 | 1,128.2 |
| `produced_total` | 1,359,513 | 2,102,974 |
| `partitions` | 6 | 6 |

The simulator sent 743,461 events in 675 seconds. That is about 1,100 events per second.

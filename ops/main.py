"""StreamPulse ops: Kafka lag + Redis throughput snapshot, refreshed every OPS_INTERVAL_S,
plus the Saarthi telemetry beacon that posts metrics:summary every BEACON_INTERVAL_S."""
import asyncio
import json
import logging
import os
import threading
import time
from contextlib import asynccontextmanager, suppress
from datetime import datetime, timezone
from pathlib import Path

import httpx
import redis
from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient
from fastapi import FastAPI

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092,kafka2:9092,kafka3:9092")
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
CONTRACTS_DIR = Path(os.getenv("CONTRACTS_DIR", "/contracts"))
INTERVAL_S = float(os.getenv("OPS_INTERVAL_S", "2"))
KAFKA_TIMEOUT_S = 2.0

# Contract (schemas.md §2): ops owns metrics:summary and ch:metrics.
SUMMARY_KEY = "metrics:summary"
METRICS_CHANNEL = "ch:metrics"
INGEST_TOPICS = ("player_heartbeat", "engagement_event")

# Saarthi beacon (PROJECT_RULES §12). Values come only from .env; the keys are never logged.
SAARTHI_URL = os.getenv("SAARTHI_URL", "").strip()
SAARTHI_APIKEY = os.getenv("SAARTHI_APIKEY", "").strip()
HACK_ID = os.getenv("HACK_ID", "").strip()
TEAM_ID = os.getenv("TEAM_ID", "").strip()
BEACON_KEY = os.getenv("BEACON_KEY", "").strip()
BEACON_INTERVAL_S = 10.0
BEACON_TIMEOUT_S = 5.0
# metrics:summary fields forwarded to Saarthi, coerced back from Redis strings to numbers.
BEACON_NUMERIC_FIELDS = (
    "sim_eps", "kafka_eps", "stream_eps", "partitions", "lag", "hot_writes_ps",
    "ai_scored_ps", "ai_p95_ms", "e2e_p95_ms", "ws_clients", "gold_rows",
    "produced_total", "processed_total",
)

log = logging.getLogger("ops")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
# httpx logs every request URL at INFO; the beacon URL may embed credentials, so keep it quiet.
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)


def load_topics() -> tuple[list[str], list[str]]:
    """Topic names and committed-offset consumer groups, straight from the frozen contract."""
    spec = json.loads((CONTRACTS_DIR / "topics.json").read_text())
    topics = [t["name"] for t in spec["topics"]]
    # spark-stream tracks offsets in its checkpoint, not a Kafka group, so its lag comes
    # from metrics:stream instead. ops never commits, so it has no lag of its own.
    derived = sorted({c for t in spec["topics"] for c in t["consumers"]} - {"spark-stream", "ops"})
    override = os.getenv("OPS_CONSUMER_GROUPS")
    groups = [g.strip() for g in override.split(",") if g.strip()] if override else derived
    return topics, groups


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def num(h: dict, key: str) -> float | None:
    try:
        return float(h[key])
    except (KeyError, TypeError, ValueError):
        return None


class Collector:
    def __init__(self) -> None:
        self.topics, self.groups = load_topics()
        self.redis = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True,
                                 socket_timeout=2, socket_connect_timeout=2)
        self.admin = AdminClient({"bootstrap.servers": BOOTSTRAP, "client.id": "ops"})
        # Used only for metadata and watermark reads: it never subscribes or commits.
        self.consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "ops-watermarks",
                                  "enable.auto.commit": False, "client.id": "ops"})
        self.ends: dict[str, dict[int, int]] = {}
        self.prev_ingest: tuple[float, int] | None = None
        self.snapshot: dict = {}
        self.kafka_ok = False
        self.redis_ok = False

    # ---------- Kafka ----------
    def refresh_end_offsets(self) -> None:
        md = self.consumer.list_topics(timeout=KAFKA_TIMEOUT_S)
        for topic in self.topics:
            tmd = md.topics.get(topic)
            if tmd is None or tmd.error:
                continue
            known = self.ends.setdefault(topic, {})
            for p in tmd.partitions:
                try:
                    _, high = self.consumer.get_watermark_offsets(
                        TopicPartition(topic, p), timeout=KAFKA_TIMEOUT_S, cached=False)
                    known[p] = high
                except KafkaException:
                    # Leader mid-election (e.g. during the broker-kill drill): keep the last
                    # good value so kafka_eps and lag don't spike from a missing partition.
                    pass

    def group_lag(self, group: str) -> int | None:
        try:
            futures = self.admin.list_consumer_group_offsets(
                [ConsumerGroupTopicPartitions(group)], request_timeout=KAFKA_TIMEOUT_S)
            committed = futures[group].result().topic_partitions
        except KafkaException:
            return None
        lag, seen = 0, False
        for tp in committed:
            end = self.ends.get(tp.topic, {}).get(tp.partition)
            if tp.error or tp.offset < 0 or end is None:
                continue  # no committed offset yet
            lag += max(end - tp.offset, 0)
            seen = True
        # A group that has never committed is "unknown", not "caught up".
        return lag if seen else None

    def spark_lag(self, stream: dict) -> int | None:
        # Expects Spark's progress format: {"player_heartbeat": {"0": 123, ...}, ...}
        try:
            processed = json.loads(stream["end_offsets"])
        except (KeyError, TypeError, ValueError):
            return None
        lag = 0
        for topic, parts in processed.items():
            for p, offset in parts.items():
                end = self.ends.get(topic, {}).get(int(p))
                if end is not None:
                    lag += max(end - int(offset), 0)
        return lag

    def kafka_eps(self) -> float | None:
        now = time.monotonic()
        total = sum(sum(self.ends.get(t, {}).values()) for t in INGEST_TOPICS)
        prev, self.prev_ingest = self.prev_ingest, (now, total)
        if prev is None or now <= prev[0]:
            return None
        return round(max(total - prev[1], 0) / (now - prev[0]), 1)

    # ---------- Snapshot ----------
    def collect(self) -> dict:
        r = self.redis
        sim, stream, ml, app_m, batch = (r.hgetall(f"metrics:{k}") for k in ("sim", "stream", "ml", "app", "batch"))
        hot_writes_ps = int(r.info("stats")["instantaneous_ops_per_sec"])
        self.redis_ok = True

        lag_by_consumer: dict[str, int | None] = {}
        kafka_eps = partitions = None
        try:
            self.refresh_end_offsets()
            kafka_eps = self.kafka_eps()
            partitions = len(self.ends.get("player_heartbeat", {})) or None
            lag_by_consumer["spark-stream"] = self.spark_lag(stream)
            for g in self.groups:
                lag_by_consumer[g] = self.group_lag(g)
            self.kafka_ok = True
        except KafkaException as exc:
            log.warning("kafka poll failed: %s", exc)
            self.kafka_ok = False
        known_lags = [v for v in lag_by_consumer.values() if v is not None]

        dq_passed, dq_total = num(batch, "dq_checks_passed"), num(batch, "dq_checks_total")
        return {
            "ts": utc_now(),
            "sim_eps": num(sim, "sim_eps"),
            "kafka_eps": kafka_eps,
            "stream_eps": num(stream, "input_rps"),
            "partitions": partitions,
            "lag": sum(known_lags) if known_lags else None,
            "lag_by_consumer": lag_by_consumer,
            "hot_writes_ps": hot_writes_ps,
            "ai_scored_ps": num(ml, "ai_scored_ps"),
            "ai_p95_ms": num(ml, "ai_p95_ms"),
            "e2e_p95_ms": num(app_m, "e2e_p95_ms"),
            "ws_clients": num(app_m, "ws_clients"),
            "gold_rows": num(batch, "gold_rows"),
            "dq_checks": f"{int(dq_passed)}/{int(dq_total)}" if dq_passed is not None and dq_total else None,
            "produced_total": num(sim, "produced_total"),
            "processed_total": num(stream, "processed_total"),
            "kafka_ok": self.kafka_ok,
        }

    def publish(self, snap: dict) -> None:
        # Redis hashes are flat strings: drop unknowns, JSON-encode nested values.
        flat = {k: json.dumps(v) if isinstance(v, (dict, bool)) else v
                for k, v in snap.items() if v is not None}
        pipe = self.redis.pipeline(transaction=True)
        pipe.delete(SUMMARY_KEY)  # replace, so a field that went unknown doesn't linger stale
        pipe.hset(SUMMARY_KEY, mapping=flat)
        pipe.publish(METRICS_CHANNEL, json.dumps(snap))
        pipe.execute()

    def run(self, stop: threading.Event) -> None:
        while not stop.is_set():
            started = time.monotonic()
            try:
                self.snapshot = self.collect()
                self.publish(self.snapshot)
            except redis.RedisError as exc:
                log.warning("redis unavailable: %s", exc)
                self.redis_ok = False
            except Exception:
                log.exception("ops tick failed")
            stop.wait(max(0.0, INTERVAL_S - (time.monotonic() - started)))

    def close(self) -> None:
        self.consumer.close()
        self.redis.close()


class Beacon:
    """Posts the live metrics:summary counters to the Saarthi telemetry endpoint.

    Secrets (SAARTHI_APIKEY, BEACON_KEY) live only in request headers: they are never
    logged, never stored in status fields, and never part of /health or /metrics.
    """

    def __init__(self, collector: Collector) -> None:
        self.collector = collector
        self.enabled = bool(SAARTHI_URL and BEACON_KEY)
        self.last_ts: str | None = None
        self.last_status = "pending" if self.enabled else "disabled"
        self.sent_ok = 0
        self.sent_failed = 0

    def status(self) -> dict:
        return {
            "beacon_enabled": self.enabled,
            "last_beacon_ts": self.last_ts,
            "last_beacon_status": self.last_status,
            "beacon_sent_ok": self.sent_ok,
            "beacon_sent_failed": self.sent_failed,
        }

    def _headers(self) -> dict:
        return {"Content-Type": "application/json", "apikey": SAARTHI_APIKEY}

    def _read_summary(self) -> dict:
        # Same thread-safe client the collector uses; hgetall is a single blocking call.
        return self.collector.redis.hgetall(SUMMARY_KEY)

    def build_payload(self, summary: dict) -> dict:
        metrics = {k: v for k in BEACON_NUMERIC_FIELDS if (v := num(summary, k)) is not None}
        dq = summary.get("dq_checks")
        if dq:
            metrics["dq_checks"] = int(dq.split("/")[0])
        return {
            "action": "hack_beacon",
            "hack": int(HACK_ID),
            "team": int(TEAM_ID),
            "key": BEACON_KEY,
            "m": metrics,
        }

    async def send_once(self, client: httpx.AsyncClient) -> None:
        try:
            summary = await asyncio.to_thread(self._read_summary)
        except redis.RedisError:
            summary = {}  # still beacon: a degraded heartbeat is better than silence
        payload = self.build_payload(summary)
        try:
            resp = await client.post(SAARTHI_URL, json=payload, headers=self._headers())
            ok = resp.is_success
            self.last_status = f"ok:{resp.status_code}" if ok else f"http_error:{resp.status_code}"
        except httpx.TimeoutException:
            ok, self.last_status = False, "timeout"
        except httpx.HTTPError as exc:
            # Class name only: exception text can echo the request (URL/headers).
            ok, self.last_status = False, f"error:{type(exc).__name__}"
        self.last_ts = utc_now()
        if ok:
            self.sent_ok += 1
        else:
            self.sent_failed += 1
            log.warning("beacon post failed: %s", self.last_status)

    async def run(self) -> None:
        async with httpx.AsyncClient(timeout=BEACON_TIMEOUT_S) as client:
            while True:
                started = time.monotonic()
                try:
                    await self.send_once(client)
                except Exception as exc:  # never let the beacon take sp-ops down
                    self.sent_failed += 1
                    self.last_status = f"error:{type(exc).__name__}"
                    log.warning("beacon tick failed: %s", self.last_status)
                await asyncio.sleep(max(0.0, BEACON_INTERVAL_S - (time.monotonic() - started)))


@asynccontextmanager
async def lifespan(app: FastAPI):
    collector = Collector()
    stop = threading.Event()
    # Kafka and Redis clients here are blocking, so the poll loop lives in its own thread
    # instead of stalling the event loop that serves /health.
    worker = threading.Thread(target=collector.run, args=(stop,), name="ops-collector", daemon=True)
    worker.start()
    app.state.collector = collector

    beacon = Beacon(collector)
    app.state.beacon = beacon
    beacon_task = None
    if beacon.enabled:
        beacon_task = asyncio.create_task(beacon.run(), name="saarthi-beacon")
        log.info("saarthi beacon enabled: posting every %ss", int(BEACON_INTERVAL_S))
    else:
        log.info("saarthi beacon disabled: SAARTHI_URL or BEACON_KEY not set")

    yield

    if beacon_task is not None:
        beacon_task.cancel()
        with suppress(asyncio.CancelledError):
            await beacon_task
    stop.set()
    worker.join(timeout=INTERVAL_S + 5)
    collector.close()


app = FastAPI(title="StreamPulse Ops", lifespan=lifespan)


@app.get("/health")
def health():
    c: Collector = app.state.collector
    # Always 200: ops must stay up (and visible) precisely when Kafka or Redis is degraded.
    return {
        "status": "ok" if c.kafka_ok and c.redis_ok else "degraded",
        "redis": c.redis_ok,
        "kafka": c.kafka_ok,
        "last_tick": c.snapshot.get("ts"),
        **app.state.beacon.status(),
    }


@app.get("/metrics")
def metrics():
    return {**app.state.collector.snapshot, **app.state.beacon.status()}

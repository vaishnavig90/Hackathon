"""SIM_MODE=LIVE: stream heartbeats + engagement to Kafka, react to ML actions and NOC traffic shifts.

Scheduling: sessions are spread over 100 slots of 100 ms; each slot fires once per 10 s, so every
session emits exactly one heartbeat per 10 s and load stays flat (10k sessions ~ 1,000 hb/s).
All session state is mutated on the asyncio loop thread only; the Kafka consumer thread hands
messages over through a queue.
"""
from __future__ import annotations
import time
import asyncio
import logging
import queue
import random
import threading


import orjson
import redis
from confluent_kafka import Consumer, KafkaError, Producer

from config import Settings
from engine import HEARTBEAT_S, LADDER, Engine, Reference, Session, now_iso

log = logging.getLogger("simulator.live")

TOPIC_HEARTBEAT = "player_heartbeat"
TOPIC_ENGAGEMENT = "engagement_event"
TOPIC_ACTIONS = "player_actions"
TOPIC_CDN = "cdn_commands"
METRICS_KEY = "metrics:sim"
CONSUMER_GROUP = "simulator"

SLOTS = 100
TICK_S = HEARTBEAT_S / SLOTS
MAX_CATCHUP_SLOTS = SLOTS
INBOX_BATCH = 5000

BAD_KINDS = ("json", "missing_field", "out_of_range")


def producer_config(bootstrap: str) -> dict:
    # contracts/topics.json producer_defaults
    return {
        "bootstrap.servers": bootstrap,
        "client.id": "simulator",
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 20,
        "compression.type": "lz4",
        "batch.size": 65536,
        "queue.buffering.max.messages": 1_000_000,
        "queue.buffering.max.kbytes": 512 * 1024,
    }


class RateLimitedLog:
    def __init__(self, every_s: float = 10.0):
        self.every_s = every_s
        self._last: dict[str, float] = {}

    def warn(self, key: str, msg: str, *args) -> None:
        now = time.monotonic()
        if now - self._last.get(key, 0.0) >= self.every_s:
            self._last[key] = now
            log.warning(msg, *args)


class LiveSimulator:
    def __init__(self, settings: Settings, ref: Reference):
        if not settings.kafka_bootstrap or not settings.redis_host:
            raise RuntimeError("LIVE mode needs KAFKA_BOOTSTRAP_SERVERS and REDIS_HOST in the environment")
        self.settings = settings
        self.ref = ref
        self.rng = random.Random(settings.seed)
        self.engine = Engine(ref, self.rng)
        self.producer = Producer(producer_config(settings.kafka_bootstrap))
        self.inbox: queue.SimpleQueue = queue.SimpleQueue()
        self.rlog = RateLimitedLog()

        self.paused = False
        self.surge_factor = 1.0
        self.slots: list[list[Session]] = [[] for _ in range(SLOTS)]
        self.sessions: dict[str, Session] = {}
        self.retiring = 0
        self.shifts: list[dict] = []
        self.started_at = now_iso()
        self.sim_eps = 0.0
        self._reset_counters()

        self._stop = threading.Event()
        self._tasks: list[asyncio.Task] = []
        self._consumer_thread: threading.Thread | None = None
        self.demo = self._spawn_demo(time.time())

    # ------------------------------------------------------------------ lifecycle
    async def start(self) -> None:
        self._consumer_thread = threading.Thread(target=self._consume_loop, name="sim-consumer", daemon=True)
        self._consumer_thread.start()
        self._tasks = [asyncio.create_task(self._tick_loop()), asyncio.create_task(self._metrics_loop())]
        log.info("LIVE simulator started: base=%d sessions, bootstrap=%s", self.settings.sessions_base, self.settings.kafka_bootstrap)

    async def stop(self) -> None:
        self._stop.set()
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        remaining = await asyncio.to_thread(self.producer.flush, 10)
        if remaining:
            log.warning("%d messages not delivered at shutdown", remaining)
        if self._consumer_thread:
            self._consumer_thread.join(timeout=5)

    # ------------------------------------------------------------------ counters
    def _reset_counters(self) -> None:
        self.counters = {
            "heartbeat_acked": 0,
            "engagement_acked": 0,
            "bad_injected_acked": 0,
            "enqueued_total": 0,
            "delivery_errors": 0,
            "actions_applied_total": 0,
            "cdn_moves_total": 0,
        }
        self.counters_reset_at = now_iso()
        self._counter_epoch = getattr(self, "_counter_epoch", 0) + 1

    @property
    def produced_total(self) -> int:
        # Every record the brokers acknowledged on the two input topics (what Spark will read).
        c = self.counters
        return c["heartbeat_acked"] + c["engagement_acked"] + c["bad_injected_acked"]

    def _on_delivery(self, err, msg) -> None:
        if err is not None:
            self.counters["delivery_errors"] += 1
            self.rlog.warn("delivery", "delivery failed (%s): %s", msg.topic(), err)
            return
        topic = msg.topic()
        if topic == TOPIC_ENGAGEMENT:
            self.counters["engagement_acked"] += 1
        elif msg.key() and msg.key().startswith(b"BAD-"):
            self.counters["bad_injected_acked"] += 1
        else:
            self.counters["heartbeat_acked"] += 1

    # ------------------------------------------------------------------ kafka out
    def _produce(self, topic: str, key: str | None, payload: bytes) -> None:
        while True:
            try:
                self.producer.produce(topic, value=payload, key=key, on_delivery=self._on_delivery)
                self.counters["enqueued_total"] += 1
                return
            except BufferError:
                # Local queue full (e.g. brokers unreachable): serve callbacks and retry, never drop.
                self.rlog.warn("buffer", "producer queue full, backing off")
                self.producer.poll(0.05)

    # ------------------------------------------------------------------ population
    @property
    def target_sessions(self) -> int:
        return max(1, int(round(self.settings.sessions_base * self.surge_factor)))

    def _add(self, s: Session) -> None:
        self.sessions[s.session_id] = s
        self.slots[self.rng.randrange(SLOTS)].append(s)

    def _spawn_demo(self, now: float) -> Session:
        demo = self.engine.demo_session(now, self.settings.demo_session_id, self.settings.demo_user_id)
        self._add(demo)
        return demo

    def _rebalance(self, now: float) -> None:
        active = len(self.sessions) - self.retiring
        target = self.target_sessions
        if active < target:
            for _ in range(target - active):
                self._add(self.engine.new_session(now))
        elif active > target:
            excess = active - target
            for s in self.sessions.values():
                if excess == 0:
                    break
                if not s.pinned and not s.retiring:
                    s.retiring = True
                    self.retiring += 1
                    excess -= 1

    def _process_slot(self, idx: int) -> None:
        keep: list[Session] = []
        engine, dumps = self.engine, orjson.dumps
        for s in self.slots[idx]:
            now = time.time()
            hb = engine.step(s, now)
            self._produce(TOPIC_HEARTBEAT, s.session_id, dumps(hb))
            eng = engine.maybe_engagement(s, now)
            if eng is not None:
                self._produce(TOPIC_ENGAGEMENT, s.user_id, dumps(eng))
            if s.alive:
                keep.append(s)
            else:
                self.sessions.pop(s.session_id, None)
                if s.retiring:
                    self.retiring -= 1
        self.slots[idx] = keep

    # ------------------------------------------------------------------ loops
    async def _tick_loop(self) -> None:
        t0 = time.monotonic()
        next_seq = 0
        while not self._stop.is_set():
            try:
                self._drain_inbox()
                due = int((time.monotonic() - t0) / TICK_S)
                if self.paused:
                    next_seq = due + 1
                else:
                    if due - next_seq > MAX_CATCHUP_SLOTS:
                        self.rlog.warn("lag", "tick loop behind by %d slots, skipping ahead", due - next_seq)
                        next_seq = due - MAX_CATCHUP_SLOTS
                    while next_seq <= due:
                        self._process_slot(next_seq % SLOTS)
                        next_seq += 1
                    self._rebalance(time.time())
                self.producer.poll(0)
            except Exception:
                log.exception("tick failed")
            sleep_for = t0 + next_seq * TICK_S - time.monotonic()
            await asyncio.sleep(max(0.0, sleep_for))

    async def _metrics_loop(self) -> None:
        r = redis.Redis(
            host=self.settings.redis_host,
            port=self.settings.redis_port,
            socket_timeout=1.0,
            socket_connect_timeout=1.0,
            decode_responses=True,
        )
        last_total, last_t, epoch = self.produced_total, time.monotonic(), self._counter_epoch
        while not self._stop.is_set():
            await asyncio.sleep(1.0)
            total, t = self.produced_total, time.monotonic()
            if epoch != self._counter_epoch:
                last_total, epoch = 0, self._counter_epoch
            self.sim_eps = max(0.0, (total - last_total) / (t - last_t))
            last_total, last_t = total, t
            mapping = self.metrics_fields()
            try:
                await asyncio.to_thread(r.hset, METRICS_KEY, mapping=mapping)
            except redis.RedisError as exc:
                self.rlog.warn("redis", "metrics:sim write failed: %s", exc)

    def metrics_fields(self) -> dict:
        c = self.counters
        return {
            "produced_total": self.produced_total,
            "sim_eps": round(self.sim_eps, 1),
            "heartbeat_total": c["heartbeat_acked"],
            "engagement_total": c["engagement_acked"],
            "bad_injected_total": c["bad_injected_acked"],
            "enqueued_total": c["enqueued_total"],
            "delivery_errors": c["delivery_errors"],
            "actions_applied_total": c["actions_applied_total"],
            "cdn_moves_total": c["cdn_moves_total"],
            "sessions_active": len(self.sessions) - self.retiring,
            "sessions_target": self.target_sessions,
            "surge_factor": self.surge_factor,
            "paused": int(self.paused),
            "mode": "LIVE",
            "counters_reset_at": self.counters_reset_at,
            "updated_at": now_iso(),
        }

    # ------------------------------------------------------------------ kafka in
    def _consume_loop(self) -> None:
        consumer = Consumer({
            "bootstrap.servers": self.settings.kafka_bootstrap,
            "group.id": CONSUMER_GROUP,
            "client.id": "simulator-control",
            "auto.offset.reset": "latest",
            "enable.auto.commit": True,
        })
        consumer.subscribe([TOPIC_ACTIONS, TOPIC_CDN])
        try:
            while not self._stop.is_set():
                msg = consumer.poll(0.5)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        self.rlog.warn("consume", "consumer error: %s", msg.error())
                    continue
                try:
                    self.inbox.put((msg.topic(), orjson.loads(msg.value())))
                except orjson.JSONDecodeError:
                    self.rlog.warn("decode", "skipping non-JSON message on %s", msg.topic())
        finally:
            consumer.close()

    def _drain_inbox(self) -> None:
        for _ in range(INBOX_BATCH):
            try:
                topic, payload = self.inbox.get_nowait()
            except queue.Empty:
                return
            if not isinstance(payload, dict):
                continue
            if topic == TOPIC_ACTIONS and payload.get("action") == "LOWER_BITRATE":
                s = self.sessions.get(payload.get("session_id", ""))
                if s and self.engine.apply_lower_bitrate(s, payload.get("to_kbps")):
                    self.counters["actions_applied_total"] += 1
            elif topic == TOPIC_CDN and payload.get("command") == "SHIFT_TRAFFIC":
                self.shift_traffic(payload.get("from_node"), payload.get("to_node"),
                                   payload.get("percent", 0), payload.get("requested_by", "kafka"))

    # ------------------------------------------------------------------ control API
    def shift_traffic(self, from_node, to_node, percent, requested_by: str = "api") -> int:
        nodes = self.ref.nodes
        if from_node not in nodes or to_node not in nodes or from_node == to_node:
            self.rlog.warn("shift", "ignoring SHIFT_TRAFFIC %s -> %s", from_node, to_node)
            return 0
        moved = self.engine.shift_traffic(self.sessions.values(), from_node, to_node, float(percent))
        self.counters["cdn_moves_total"] += moved
        self.shifts.append({"from_node": from_node, "to_node": to_node, "percent": percent,
                            "moved": moved, "requested_by": requested_by, "applied_at": now_iso()})
        log.info("SHIFT_TRAFFIC %s -> %s (%s%%): moved %d sessions", from_node, to_node, percent, moved)
        return moved

    def set_surge(self, factor: float) -> None:
        self.surge_factor = factor
        log.info("surge factor %.2f -> target %d sessions", factor, self.target_sessions)

    def set_fault(self, node: str, buffer_rate: float) -> None:
        self.engine.set_fault(node, buffer_rate)
        log.info("CDN fault on %s: buffer_rate=%.3f", node, buffer_rate)

    def clear_fault(self, node: str | None) -> None:
        self.engine.clear_fault(node)
        log.info("CDN fault cleared on %s", node or "all nodes")

    def match_end(self) -> None:
        if self.engine.match_live:
            self.engine.end_match()
            self.engine.next_title_for(self.demo)
            log.info("match ended: match viewers drain, engagement rises")

    def pause(self) -> None:
        self.paused = True
        log.info("paused")

    def resume(self) -> None:
        self.paused = False
        log.info("resumed")

    def reset_counters(self) -> None:
        # Settle in-flight acks first so they are not counted against the fresh window.
        self.producer.flush(2.0)
        self._reset_counters()
        self.sim_eps = 0.0
        log.info("live counters reset")

    def reset(self, pause: bool = False, reset_counters: bool = True) -> None:
        """Clean baseline: base sessions, no surge/faults/shifts, match live, demo viewer re-pinned."""
        while True:
            try:
                self.inbox.get_nowait()
            except queue.Empty:
                break
        self.engine.reset_scenario()
        self.surge_factor = 1.0
        self.slots = [[] for _ in range(SLOTS)]
        self.sessions = {}
        self.retiring = 0
        self.shifts = []
        now = time.time()
        self.demo = self._spawn_demo(now)
        self._rebalance(now)
        self.paused = pause
        if reset_counters:
            self.reset_counters()
        log.info("reset to baseline (%d sessions, paused=%s)", self.target_sessions, pause)

    def inject_bad(self, count: int, kind: str) -> dict:
        kinds = BAD_KINDS if kind == "mixed" else (kind,)
        sent: dict[str, int] = {}
        for i in range(count):
            k = kinds[i % len(kinds)]
            key = f"BAD-{self.rng.randrange(10**8):08d}"
            ts = now_iso()
            if k == "json":
                payload = f'{{"session_id":"{key}","user_id":"U-0","bitrate_kbps":30'.encode()
            elif k == "missing_field":
                payload = orjson.dumps({"user_id": "U-00002", "content_id": "MATCH-FINAL-001", "event": "heartbeat", "timestamp": ts})
            else:
                payload = orjson.dumps({
                    "session_id": key, "user_id": "U-00002", "content_id": "MATCH-FINAL-001",
                    "cdn_node": "PUN-01", "city": "Pune", "device": "web", "bitrate_kbps": 123456,
                    "buffering_ms": 99999, "dropped_frames": -1, "event": "heartbeat", "timestamp": ts,
                })
            self._produce(TOPIC_HEARTBEAT, key, payload)
            sent[k] = sent.get(k, 0) + 1
        self.producer.poll(0)
        log.info("injected %d malformed records into %s: %s", count, TOPIC_HEARTBEAT, sent)
        return sent

    def state(self) -> dict:
        d = self.demo
        return {
            "mode": "LIVE",
            "paused": self.paused,
            "surge_factor": self.surge_factor,
            "sessions_base": self.settings.sessions_base,
            "sessions_target": self.target_sessions,
            "sessions_active": len(self.sessions) - self.retiring,
            "match_live": self.engine.match_live,
            "faults": self.engine.faults(),
            "traffic_shifts": self.shifts[-20:],
            "sim_eps": round(self.sim_eps, 1),
            "counters": {"produced_total": self.produced_total, **self.counters},
            "counters_reset_at": self.counters_reset_at,
            "demo_session": {
                "session_id": d.session_id, "user_id": d.user_id, "content_id": d.content_id,
                "cdn_node": d.cdn_node, "city": d.city, "device": d.device, "bitrate_kbps": d.bitrate,
                "rebuffer_ratio_60s": round(d.rebuffer_ratio_60s(), 4),
            },
            "bitrate_ladder": list(LADDER),
            "reference_source": self.ref.source,
            "started_at": self.started_at,
            "server_ts": now_iso(),
        }

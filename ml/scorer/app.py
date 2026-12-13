"""ml-scorer (:8002): real-time churn scorer + session-aware re-ranker.

HTTP (contracts/schemas.md section 3):
  GET /health            liveness + model / Kafka / Redis state
  GET /metrics           live scorer metrics (same numbers as Redis metrics:ml)
  GET /rerank/{user_id}  top 10 up-next: ALS rec:{user_id} (or rec:popular:{language}) re-ranked with
                         recent:{user_id} (last 15 min), trending:10m and catalog:{content_id}

Churn loop (background thread, consumer group `ml-scorer` on player_heartbeat):
  micro-batches of up to 500 messages / 100 ms -> rolling 60 s features (churn_features.py)
  -> vectorised LightGBM predict -> session:{id} (TTL 120 s), atrisk:sessions (score >= 0.3),
  LOWER_BITRATE one ladder step (max once per 60 s per session) -> Kafka player_actions,
  recovered:count when a switched session drops below 0.2, metrics:ml every second,
  Pub/Sub ch:actions (player_actions payloads) and ch:atrisk (at-risk / recovered transitions).
"""

from __future__ import annotations

import logging
import sys
import threading
import time
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path

import numpy as np
import orjson
from fastapi import FastAPI

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from churn_features import SessionState, lower_step  # noqa: E402
from common import (ALS_MODEL_VERSION, CATALOGUE_PATH, CHURN_MODEL_PATH, CHURN_MODEL_VERSION,  # noqa: E402
                    DEMO_USER_ID, KAFKA_BOOTSTRAP_SERVERS, MATCH_CONTENT_ID, PRODUCER_DEFAULTS, USERS_PATH,
                    iso_ms, parse_iso_ms, redis_client, utc_now_iso)
from rerank import rerank, session_profile  # noqa: E402

log = logging.getLogger("ml.scorer")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

TOPIC_HEARTBEAT = "player_heartbeat"
TOPIC_ACTIONS = "player_actions"
CONSUMER_GROUP = "ml-scorer"
BATCH_MAX = 500
BATCH_WAIT_S = 0.1
ATRISK_THRESHOLD = 0.3
RECOVERED_THRESHOLD = 0.2
ACTION_COOLDOWN_MS = 60_000
SESSION_TTL_S = 120
SESSION_IDLE_S = 120
LATENCY_WINDOW_S = 60
DEFAULT_LANGUAGE = "Hindi"
TOP_K = 10


class ChurnScorer:
    def __init__(self) -> None:
        self.booster = None
        self.model_loaded_at: str | None = None
        self.sessions: dict[str, dict] = {}
        self.watched: dict[str, set[str]] = {}
        self.watched_day = time.strftime("%Y-%m-%d", time.gmtime())
        self.node_ratio: dict[str, float] = {}
        self.latency = deque()        # (wall_s, ms) action written - message consumed
        self.event_latency = deque()  # (wall_s, ms) scored_at - event timestamp
        self.scored = deque()         # (wall_s, n)
        self.scored_total = 0
        self.actions_total = 0
        self.recovered_total = 0
        self.errors = 0
        self.running = False
        self.consumer_ok = False
        self.last_batch_at: str | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    # ------------------------------------------------------------------ lifecycle
    def start(self) -> None:
        self._thread = threading.Thread(target=self._run_forever, name="churn-scorer", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=5)

    def load_model(self) -> bool:
        if not CHURN_MODEL_PATH.exists():
            return False
        import lightgbm as lgb

        self.booster = lgb.Booster(model_file=str(CHURN_MODEL_PATH))
        self.model_loaded_at = utc_now_iso()
        log.info("loaded churn model %s", CHURN_MODEL_PATH)
        return True

    def _run_forever(self) -> None:
        while not self._stop.is_set():
            try:
                self._run()
            except Exception:
                self.errors += 1
                self.consumer_ok = False
                log.exception("scorer loop crashed; restarting in 2 s")
                self._stop.wait(2)

    # ------------------------------------------------------------------ main loop
    def _run(self) -> None:
        from confluent_kafka import Consumer, Producer

        while self.booster is None and not self._stop.is_set():
            if self.load_model():
                break
            log.warning("churn model %s not found; retrying in 10 s", CHURN_MODEL_PATH)
            self._stop.wait(10)

        r = redis_client()
        r.delete("atrisk:sessions")  # sole writer; in-memory session state starts empty
        consumer = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS, "group.id": CONSUMER_GROUP,
                             "auto.offset.reset": "latest", "enable.auto.commit": True,
                             "auto.commit.interval.ms": 500,
                             "client.id": "ml-scorer"})
        producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS, "client.id": "ml-scorer",
                             **PRODUCER_DEFAULTS})
        consumer.subscribe([TOPIC_HEARTBEAT])
        self.running = True
        log.info("consuming %s as group %s from %s", TOPIC_HEARTBEAT, CONSUMER_GROUP, KAFKA_BOOTSTRAP_SERVERS)
        next_metrics = next_nodes = next_cleanup = 0.0
        try:
            while not self._stop.is_set():
                msgs = consumer.consume(num_messages=BATCH_MAX, timeout=BATCH_WAIT_S)
                self.consumer_ok = True
                if msgs:
                    self._score_batch(msgs, r, producer)
                producer.poll(0)
                now = time.time()
                if now >= next_nodes:
                    self._refresh_node_ratios(r)
                    next_nodes = now + 2
                if now >= next_cleanup:
                    self._cleanup(r, now)
                    next_cleanup = now + 10
                if now >= next_metrics:
                    self._write_metrics(r, now)
                    next_metrics = now + 1
        finally:
            self.running = False
            producer.flush(5)
            consumer.close()

    def _score_batch(self, msgs, r, producer) -> None:
        t_consumed = time.time()
        rows, feats = [], []
        stopped = []
        for m in msgs:
            if m.error():
                continue
            try:
                ev = orjson.loads(m.value())
                sid = ev["session_id"]
                ts_ms = parse_iso_ms(ev.get("timestamp")) or int(t_consumed * 1000)
                bitrate = int(ev.get("bitrate_kbps") or 0)
                buf = int(ev.get("buffering_ms") or 0)
                dropped = int(ev.get("dropped_frames") or 0)
            except (orjson.JSONDecodeError, KeyError, TypeError, ValueError):
                continue  # malformed rows are Spark's DLQ concern; never crash the scorer
            if ev.get("event") == "stop":
                stopped.append(sid)
                continue
            s = self.sessions.get(sid)
            if s is None:
                s = self.sessions[sid] = {"state": SessionState(), "last_action_ts": -ACTION_COOLDOWN_MS,
                                          "atrisk": False, "switched": False, "last_action": None}
            s.update(user_id=ev.get("user_id"), content_id=ev.get("content_id"), cdn_node=ev.get("cdn_node"),
                     device=ev.get("device"), bitrate=bitrate, seen=t_consumed, event_ts=ev.get("timestamp"),
                     ts_ms=ts_ms)
            s["state"].update(ts_ms, bitrate, buf, dropped)
            feats.append(s["state"].features(ts_ms, bitrate, ev.get("device") or "",
                                             self.node_ratio.get(ev.get("cdn_node"), 0.0)))
            rows.append((sid, s))
            self._mark_watched(ev.get("user_id"), ev.get("content_id"))

        pipe = r.pipeline(transaction=False)
        for sid in stopped:
            self.sessions.pop(sid, None)
            pipe.zrem("atrisk:sessions", sid)
        if not rows:
            pipe.execute()
            return

        probs = self.booster.predict(np.asarray(feats, dtype=np.float64))
        scored_at = utc_now_iso()
        now_ms = int(time.time() * 1000)
        actions, atrisk_events = [], []
        for (sid, s), p in zip(rows, probs):
            p = float(p)
            key = f"session:{sid}"
            fields = {"churn_score": round(p, 4), "bitrate_kbps": s["bitrate"], "cdn_node": s["cdn_node"] or "",
                      "user_id": s["user_id"] or "", "content_id": s["content_id"] or "",
                      "model_version": CHURN_MODEL_VERSION, "scored_at": scored_at}
            if p >= ATRISK_THRESHOLD:
                pipe.zadd("atrisk:sessions", {sid: round(p, 4)})
                if not s["atrisk"]:
                    s["atrisk"] = True
                    atrisk_events.append(self._atrisk_event(sid, s, p, "at_risk", scored_at))
                to_kbps = lower_step(s["bitrate"])
                if to_kbps and now_ms - s["last_action_ts"] >= ACTION_COOLDOWN_MS:
                    action = {"session_id": sid, "action": "LOWER_BITRATE", "from_kbps": s["bitrate"],
                              "to_kbps": to_kbps, "churn_score": round(p, 4), "model_version": CHURN_MODEL_VERSION,
                              "scored_at": scored_at, "event_timestamp": s["event_ts"]}
                    self._produce(producer, sid, action)
                    s["last_action_ts"], s["switched"], s["last_action"] = now_ms, True, "LOWER_BITRATE"
                    actions.append(action)
            else:
                if s["atrisk"]:
                    s["atrisk"] = False
                    pipe.zrem("atrisk:sessions", sid)
                if s["switched"] and p < RECOVERED_THRESHOLD:
                    s["switched"] = False
                    s["last_action"] = "RECOVERED"
                    pipe.incr("recovered:count")
                    self.recovered_total += 1
                    atrisk_events.append(self._atrisk_event(sid, s, p, "recovered", scored_at))
            if s["last_action"]:
                fields["last_action"] = s["last_action"]
            pipe.hset(key, mapping=fields)
            pipe.expire(key, SESSION_TTL_S)
        if actions:
            pipe.publish("ch:actions", orjson.dumps(actions))
        if atrisk_events:
            pipe.publish("ch:atrisk", orjson.dumps(atrisk_events))
        pipe.execute()

        t_done = time.time()
        self.scored_total += len(rows)
        self.actions_total += len(actions)
        self.scored.append((t_done, len(rows)))
        self.latency.append((t_done, (t_done - t_consumed) * 1000.0))
        # event -> score latency, sampled from the newest event in the batch
        newest = max(s["ts_ms"] for _, s in rows)
        self.event_latency.append((t_done, max(0.0, t_done * 1000.0 - newest)))
        self.last_batch_at = iso_ms(t_done)

    @staticmethod
    def _atrisk_event(sid: str, s: dict, p: float, status: str, scored_at: str) -> dict:
        return {"session_id": sid, "user_id": s["user_id"], "churn_score": round(p, 4), "cdn_node": s["cdn_node"],
                "bitrate_kbps": s["bitrate"], "status": status, "scored_at": scored_at}

    def _produce(self, producer, sid: str, action: dict) -> None:
        payload = orjson.dumps(action)
        try:
            producer.produce(TOPIC_ACTIONS, key=sid, value=payload, on_delivery=self._on_delivery)
        except BufferError:
            producer.poll(0.05)
            producer.produce(TOPIC_ACTIONS, key=sid, value=payload, on_delivery=self._on_delivery)

    def _on_delivery(self, err, _msg) -> None:
        if err is not None:
            self.errors += 1
            log.warning("player_actions delivery failed: %s", err)

    def _mark_watched(self, user_id: str | None, content_id: str | None) -> None:
        if not user_id or not content_id:
            return
        day = time.strftime("%Y-%m-%d", time.gmtime())
        if day != self.watched_day:
            self.watched, self.watched_day = {}, day
        self.watched.setdefault(user_id, set()).add(content_id)

    def _refresh_node_ratios(self, r) -> None:
        try:
            snap = orjson.loads(r.get("snap:qoe:cdn") or b"[]")
            self.node_ratio = {row["cdn_node"]: float(row.get("rebuffer_ratio") or 0.0)
                               for row in snap if isinstance(row, dict) and row.get("cdn_node")}
        except (orjson.JSONDecodeError, TypeError, ValueError):
            pass

    def _cleanup(self, r, now: float) -> None:
        idle = [sid for sid, s in self.sessions.items() if now - s["seen"] > SESSION_IDLE_S]
        if not idle:
            return
        for sid in idle:
            self.sessions.pop(sid, None)
        r.zrem("atrisk:sessions", *idle)

    @staticmethod
    def _p95(samples: deque, now: float) -> float | None:
        while samples and now - samples[0][0] > LATENCY_WINDOW_S:
            samples.popleft()
        if not samples:
            return None
        return round(float(np.percentile([v for _, v in samples], 95)), 1)

    def metrics(self, now: float | None = None) -> dict:
        now = now or time.time()
        while self.scored and now - self.scored[0][0] > 10:
            self.scored.popleft()
        return {
            "ai_p95_ms": self._p95(self.latency, now),
            "ai_scored_ps": round(sum(n for _, n in self.scored) / 10.0, 1),
            "event_to_score_p95_ms": self._p95(self.event_latency, now),
            "scored_total": self.scored_total,
            "actions_total": self.actions_total,
            "recovered_total": self.recovered_total,
            "sessions_tracked": len(self.sessions),
            "model_version": CHURN_MODEL_VERSION,
            "model_loaded": self.booster is not None,
            "last_batch_at": self.last_batch_at,
            "errors": self.errors,
            "updated_at": utc_now_iso(),
        }

    def _write_metrics(self, r, now: float) -> None:
        m = self.metrics(now)
        m["atrisk_count"] = r.zcard("atrisk:sessions")
        r.hset("metrics:ml", mapping={k: ("" if v is None else str(v).lower() if isinstance(v, bool) else v)
                                      for k, v in m.items()})


class Recommender:
    """Static lookups for /rerank: user -> language, genre -> popular titles (from reference Parquet)."""

    def __init__(self) -> None:
        self.user_language: dict[str, str] = {}
        self.genre_pool: dict[str, list[str]] = {}
        self.loaded = False

    def load(self) -> None:
        try:
            import pandas as pd

            users = pd.read_parquet(USERS_PATH, columns=["user_id", "preferred_language"])
            self.user_language = dict(zip(users["user_id"], users["preferred_language"]))
            cat = pd.read_parquet(CATALOGUE_PATH, columns=["content_id", "genre", "popularity", "kind"])
            cat = cat[cat["kind"] == "title"].sort_values("popularity", ascending=False)
            cat["primary"] = cat["genre"].str.split("|").str[0]
            self.genre_pool = {g: grp["content_id"].head(15).tolist() for g, grp in cat.groupby("primary")}
            self.loaded = True
            log.info("recommender lookups: %d users, %d genre pools", len(self.user_language), len(self.genre_pool))
        except Exception as exc:  # reference not built yet -> rerank still works from Redis alone
            log.warning("reference parquet not loaded (%s); /rerank uses Redis only", exc)


scorer = ChurnScorer()
recommender = Recommender()
_redis = None


def redis_conn():
    global _redis
    if _redis is None:
        _redis = redis_client()
    return _redis


@asynccontextmanager
async def lifespan(_app: FastAPI):
    recommender.load()
    scorer.start()
    yield
    scorer.stop()


app = FastAPI(title="StreamPulse ML Scorer & Re-Ranker", lifespan=lifespan)


@app.get("/health")
def health() -> dict:
    try:
        redis_ok = bool(redis_conn().ping())
    except Exception:
        redis_ok = False
    ok = redis_ok and scorer.booster is not None and scorer.running
    return {"status": "ok" if ok else "degraded", "service": "ml-scorer", "redis": redis_ok,
            "kafka_consumer": scorer.consumer_ok, "scorer_running": scorer.running,
            "model_version": CHURN_MODEL_VERSION, "model_loaded": scorer.booster is not None,
            "model_loaded_at": scorer.model_loaded_at, "als_model_version": ALS_MODEL_VERSION,
            "reference_loaded": recommender.loaded, "timestamp": utc_now_iso()}


@app.get("/metrics")
def metrics() -> dict:
    return scorer.metrics()


def _loads_list(raw) -> list[dict]:
    if not raw:
        return []
    try:
        data = orjson.loads(raw)
    except orjson.JSONDecodeError:
        return []
    return [d for d in data if isinstance(d, dict) and d.get("content_id")] if isinstance(data, list) else []


@app.get("/rerank/{user_id}")
def rerank_endpoint(user_id: str, k: int = TOP_K) -> dict:
    t0 = time.perf_counter()
    k = max(1, min(k, 50))
    r = redis_conn()
    now_ms = int(time.time() * 1000)
    pipe = r.pipeline(transaction=False)
    pipe.get(f"rec:{user_id}")
    pipe.zrangebyscore(f"recent:{user_id}", now_ms - 15 * 60 * 1000, "+inf", withscores=True)
    pipe.zrevrange("trending:10m", 0, 49, withscores=True)
    raw_als, raw_recent, raw_trending = pipe.execute()

    recent = []
    for member, score in raw_recent:
        cid, _, action = member.partition("|")
        if cid and action:
            recent.append((cid, action, int(score)))
    trending = {cid: float(g) for cid, g in raw_trending if float(g) > 0}

    language = recommender.user_language.get(user_id)
    candidates = [{**c, "source": "als"} for c in _loads_list(raw_als)]
    source = "als"
    if not candidates:
        source = "popular"
        language = language or DEFAULT_LANGUAGE
        candidates = [{**c, "source": "popular"} for c in _loads_list(r.get(f"rec:popular:{language}"))]

    # Metadata for candidates + recent titles (to read the session's genres / languages).
    ids = list(dict.fromkeys([c["content_id"] for c in candidates] + [cid for cid, _, _ in recent]))
    catalog = _fetch_catalog(r, ids)
    profile = session_profile(recent, catalog, now_ms)

    # Session-driven extra candidates: popular titles of the genres / language engaged with in the last 15 min.
    floor = min((float(c.get("score") or 0.0) for c in candidates), default=0.0)
    extra_ids: list[str] = []
    for g in sorted(profile["genre"], key=profile["genre"].get, reverse=True)[:2]:
        extra_ids += recommender.genre_pool.get(g, [])[:10]
    if profile["language"]:
        top_lang = max(profile["language"], key=profile["language"].get)
        extra_ids += [c["content_id"] for c in _loads_list(r.get(f"rec:popular:{top_lang}"))[:10]]
    have = {c["content_id"] for c in candidates}
    extra_ids = [cid for cid in dict.fromkeys(extra_ids) if cid not in have]
    if extra_ids:
        catalog.update(_fetch_catalog(r, [cid for cid in extra_ids if cid not in catalog]))
        candidates += [{"content_id": cid, "score": floor, "source": "session"} for cid in extra_ids]

    candidates = [c for c in candidates if c["content_id"] != MATCH_CONTENT_ID and c["content_id"] in catalog]
    try:
        watched = set(scorer.watched.get(user_id, ()))
    except RuntimeError:  # set mutated by the scorer thread mid-copy; skip the penalty this request
        watched = set()
    items = rerank(candidates, catalog, profile, trending, watched, top_k=k)
    return {"user_id": user_id, "items": items, "source": source,
            "language": language or (catalog.get(items[0]["content_id"], {}).get("language") if items else None),
            "recent_signals_15m": len(recent), "candidates": len(candidates),
            "model_version": ALS_MODEL_VERSION, "generated_at": utc_now_iso(),
            "latency_ms": round((time.perf_counter() - t0) * 1000, 2),
            "demo_user": user_id == DEMO_USER_ID}


def _fetch_catalog(r, ids: list[str]) -> dict[str, dict]:
    if not ids:
        return {}
    pipe = r.pipeline(transaction=False)
    for cid in ids:
        pipe.hgetall(f"catalog:{cid}")
    return {cid: meta for cid, meta in zip(ids, pipe.execute()) if meta}

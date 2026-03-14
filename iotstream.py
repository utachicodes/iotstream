"""
IoTStream - Real-Time IoT Data Platform
========================================
Implementation of all six layers described in:
  "IoTStream: Design of a Real-Time IoT Data Platform
   Addressing the Structural Limitations of MQTT-Based Pipelines"
  Ndao & Bakingue, DAUST 2026

Layers:
  1. Multi-protocol ingestion  (IngestGateway)
  2. Schema gateway + backpressure (SchemaRegistry, TokenBucketRateLimiter)
  3. Partitioned ordered log   (PartitionedLog)
  4. Stream engine             (TumblingWindowAggregator, SlidingWindowAggregator,
                                SessionWindowAggregator, AlertEngine)
  5. Observability             (ObservabilityLayer)
  6. Consumer interfaces       (Consumer)

Requirements: Python 3.11+, numpy
"""

from __future__ import annotations

import time
import hashlib
from dataclasses import dataclass, field
from typing import Optional, Callable
import numpy as np

@dataclass
class StreamMessage:
    topic: str
    payload: np.ndarray          # typed signal vector
    producer_id: str
    timestamp_ns: int
    schema_version: int = 1
    sequence: int = -1           # assigned by log on commit

    def __repr__(self):
        return (f"StreamMessage(topic={self.topic!r}, producer={self.producer_id!r}, "
                f"seq={self.sequence}, payload={self.payload})")


@dataclass
class WindowAggregate:
    topic: str
    producer_id: str
    mean:  np.ndarray
    var:   np.ndarray
    min_v: np.ndarray
    max_v: np.ndarray
    count: int
    window_type: str = "tumbling"

    def __repr__(self):
        return (f"WindowAggregate({self.window_type}, topic={self.topic!r}, "
                f"count={self.count}, mean={self.mean})")


@dataclass
class AlertRecord:
    topic: str
    producer_id: str
    rule_name: str
    field: str
    value: np.ndarray
    threshold: float
    timestamp_ns: int

    def __repr__(self):
        return (f"ALERT [{self.rule_name}] topic={self.topic!r} "
                f"{self.field}={self.value} > {self.threshold}")


@dataclass
class DeadLetterEntry:
    message: StreamMessage
    reason: str
    timestamp_ns: int


class SchemaRegistry:
    """
    Validates messages against registered schemas before they enter the log.
    Unregistered topics and dimension mismatches go to the dead-letter queue.
    """

    def __init__(self):
        self._schemas: dict[str, dict] = {}
        self.dead_letter_queue: list[DeadLetterEntry] = []

    def register(self, topic: str, schema: dict):
        """
        Register a schema for a topic.
        schema = {"signal_dim": int, "version": int}
        """
        self._schemas[topic] = schema
        print(f"[SchemaRegistry] Registered topic '{topic}' with schema {schema}")

    def validate(self, msg: StreamMessage) -> bool:
        schema = self._schemas.get(msg.topic)
        if schema is None:
            self._reject(msg, "unregistered topic")
            return False
        expected_dim = schema.get("signal_dim")
        if expected_dim and len(msg.payload) != expected_dim:
            self._reject(msg, f"dim mismatch: expected {expected_dim}, got {len(msg.payload)}")
            return False
        expected_ver = schema.get("version")
        if expected_ver and msg.schema_version != expected_ver:
            self._reject(msg, f"version mismatch: expected {expected_ver}, got {msg.schema_version}")
            return False
        return True

    def _reject(self, msg: StreamMessage, reason: str):
        entry = DeadLetterEntry(msg, reason, time.time_ns())
        self.dead_letter_queue.append(entry)
        print(f"[DLQ] Rejected '{msg.topic}' from '{msg.producer_id}': {reason}")

    @property
    def dlq_size(self) -> int:
        return len(self.dead_letter_queue)


class TokenBucketRateLimiter:
    """
    Per (producer_id, topic) token bucket.
    Producers receive an explicit rejection with retry-after instead of silent drops.
    """

    def __init__(self, rate: float, burst: int):
        self.rate  = rate    # tokens/second
        self.burst = burst
        self._tokens: dict[str, float] = {}
        self._last:   dict[str, float] = {}

    def allow(self, producer_id: str, topic: str, now_ns: int) -> bool:
        key   = f"{producer_id}:{topic}"
        now_s = now_ns * 1e-9
        if key not in self._tokens:
            self._tokens[key] = float(self.burst)
            self._last[key]   = now_s
        elapsed = now_s - self._last[key]
        self._tokens[key] = min(
            float(self.burst),
            self._tokens[key] + elapsed * self.rate
        )
        self._last[key] = now_s
        if self._tokens[key] >= 1.0:
            self._tokens[key] -= 1.0
            return True
        return False   # caller receives retry-after, not a silent drop

    def retry_after_ms(self, producer_id: str, topic: str) -> float:
        """How many milliseconds until the next token is available."""
        key = f"{producer_id}:{topic}"
        tokens = self._tokens.get(key, 0.0)
        deficit = 1.0 - tokens
        return max(0.0, (deficit / self.rate) * 1000)

class PartitionedLog:
    """
    Append-only log partitioned by producer_id hash.
    Guarantees per-device message ordering via monotonic sequence numbers.
    Supports multiple independent consumer groups with per-partition offsets.
    """

    def __init__(self, n_partitions: int = 8):
        self.n = n_partitions
        self._log: list[list[tuple[int, StreamMessage]]] = [
            [] for _ in range(n_partitions)
        ]
        self._seqs:    list[int]                 = [0] * n_partitions
        self._offsets: dict[str, dict[int, int]] = {}

    def _partition(self, producer_id: str) -> int:
        h = int(hashlib.md5(producer_id.encode()).hexdigest(), 16)
        return h % self.n

    def append(self, msg: StreamMessage) -> tuple[int, int]:
        """Commit a validated message. Returns (partition, sequence)."""
        pid = self._partition(msg.producer_id)
        msg.sequence = self._seqs[pid]
        self._log[pid].append((msg.sequence, msg))
        self._seqs[pid] += 1
        return pid, msg.sequence

    def read(self, group: str, partition: int,
             max_msgs: int = 100) -> list[tuple[int, StreamMessage]]:
        """Read up to max_msgs from a partition for a named consumer group."""
        self._offsets.setdefault(group, {})
        start = self._offsets[group].get(partition, 0)
        batch = self._log[partition][start : start + max_msgs]
        self._offsets[group][partition] = start + len(batch)
        return batch

    def read_all(self, group: str, max_msgs: int = 100) -> list[tuple[int, StreamMessage]]:
        """Read from all partitions for a consumer group."""
        results = []
        for p in range(self.n):
            results.extend(self.read(group, p, max_msgs))
        return results

    def replay_from(self, partition: int, offset: int) -> list[tuple[int, StreamMessage]]:
        """Replay all messages in a partition from a given offset."""
        return self._log[partition][offset:]

    def lag(self, group: str) -> dict[int, int]:
        """Return unread message count per partition for a consumer group."""
        offsets = self._offsets.get(group, {})
        return {
            p: self._seqs[p] - offsets.get(p, 0)
            for p in range(self.n)
        }

    def total_lag(self, group: str) -> int:
        return sum(self.lag(group).values())

    @property
    def total_messages(self) -> int:
        return sum(self._seqs)


class TumblingWindowAggregator:
    """Non-overlapping fixed-count windows."""

    def __init__(self, window_size: int):
        self.window_size = window_size
        self._buf: list[np.ndarray] = []
        self._meta: list[StreamMessage] = []

    def push(self, msg: StreamMessage) -> Optional[WindowAggregate]:
        self._buf.append(msg.payload)
        self._meta.append(msg)
        if len(self._buf) < self.window_size:
            return None
        arr  = np.stack(self._buf)
        last = self._meta[-1]
        self._buf.clear()
        self._meta.clear()
        return WindowAggregate(
            topic       = last.topic,
            producer_id = last.producer_id,
            mean        = arr.mean(axis=0),
            var         = arr.var(axis=0),
            min_v       = arr.min(axis=0),
            max_v       = arr.max(axis=0),
            count       = len(arr),
            window_type = "tumbling",
        )


class SlidingWindowAggregator:
    """Overlapping windows of size W advancing by step S."""

    def __init__(self, window_size: int, step: int):
        assert step < window_size, "step must be less than window_size"
        self.window_size = window_size
        self.step        = step
        self._buf: list[StreamMessage] = []
        self._since_last_emit = 0

    def push(self, msg: StreamMessage) -> Optional[WindowAggregate]:
        self._buf.append(msg)
        self._since_last_emit += 1
        if len(self._buf) < self.window_size:
            return None
        if self._since_last_emit < self.step:
            return None
        self._since_last_emit = 0
        window = self._buf[-self.window_size:]
        arr    = np.stack([m.payload for m in window])
        last   = window[-1]
        # slide: keep the tail
        self._buf = self._buf[-(self.window_size - 1):]
        return WindowAggregate(
            topic       = last.topic,
            producer_id = last.producer_id,
            mean        = arr.mean(axis=0),
            var         = arr.var(axis=0),
            min_v       = arr.min(axis=0),
            max_v       = arr.max(axis=0),
            count       = len(arr),
            window_type = "sliding",
        )


class SessionWindowAggregator:
    """Windows that close after a period of inactivity (timeout_ns nanoseconds)."""

    def __init__(self, timeout_ns: int):
        self.timeout_ns = timeout_ns
        self._buf:      list[StreamMessage] = []
        self._last_ts:  int = 0

    def push(self, msg: StreamMessage) -> Optional[WindowAggregate]:
        now = msg.timestamp_ns
        closed = None
        if self._buf and (now - self._last_ts) > self.timeout_ns:
            # session expired: emit and start fresh
            closed = self._emit()
        self._buf.append(msg)
        self._last_ts = now
        return closed

    def flush(self) -> Optional[WindowAggregate]:
        """Force-close the current session (e.g., at end of stream)."""
        if self._buf:
            return self._emit()
        return None

    def _emit(self) -> WindowAggregate:
        arr  = np.stack([m.payload for m in self._buf])
        last = self._buf[-1]
        self._buf = []
        return WindowAggregate(
            topic       = last.topic,
            producer_id = last.producer_id,
            mean        = arr.mean(axis=0),
            var         = arr.var(axis=0),
            min_v       = arr.min(axis=0),
            max_v       = arr.max(axis=0),
            count       = len(arr),
            window_type = "session",
        )


@dataclass
class AlertRule:
    name:      str
    topic:     str
    field:     str        # "mean", "max", "min", "var"
    operator:  str        # "gt", "lt", "gte", "lte"
    threshold: float
    dim_index: int = 0    # which dimension of the vector to check


class AlertEngine:
    """Evaluates threshold rules against window aggregates."""

    def __init__(self):
        self._rules: list[AlertRule] = []
        self.alerts: list[AlertRecord] = []

    def add_rule(self, rule: AlertRule):
        self._rules.append(rule)
        print(f"[AlertEngine] Rule added: {rule.name}")

    def evaluate(self, agg: WindowAggregate) -> list[AlertRecord]:
        fired = []
        for rule in self._rules:
            if rule.topic != agg.topic:
                continue
            vec = getattr(agg, {"mean": "mean", "max": "max_v",
                                 "min": "min_v", "var": "var"}[rule.field])
            val = vec[rule.dim_index]
            triggered = {
                "gt":  val >  rule.threshold,
                "lt":  val <  rule.threshold,
                "gte": val >= rule.threshold,
                "lte": val <= rule.threshold,
            }[rule.operator]
            if triggered:
                alert = AlertRecord(
                    topic       = agg.topic,
                    producer_id = agg.producer_id,
                    rule_name   = rule.name,
                    field       = rule.field,
                    value       = vec,
                    threshold   = rule.threshold,
                    timestamp_ns= time.time_ns(),
                )
                self.alerts.append(alert)
                fired.append(alert)
        return fired


class ObservabilityLayer:
    """
    Exposes four metrics missing from standard MQTT brokers:
      1. Consumer lag per group per partition
      2. Dead-letter queue size and rate
      3. Ingestion rate per topic per partition
      4. Window aggregate history
    """

    def __init__(self, log: PartitionedLog, registry: SchemaRegistry):
        self._log      = log
        self._registry = registry
        self._ingestion_counts: dict[str, int] = {}
        self._aggregate_history: list[WindowAggregate] = []

    def record_ingestion(self, topic: str):
        self._ingestion_counts[topic] = self._ingestion_counts.get(topic, 0) + 1

    def record_aggregate(self, agg: WindowAggregate):
        self._aggregate_history.append(agg)

    def consumer_lag(self, group: str) -> dict[int, int]:
        return self._log.lag(group)

    def total_lag(self, group: str) -> int:
        return self._log.total_lag(group)

    def dlq_size(self) -> int:
        return self._registry.dlq_size

    def dlq_entries(self) -> list[DeadLetterEntry]:
        return self._registry.dead_letter_queue

    def ingestion_counts(self) -> dict[str, int]:
        return dict(self._ingestion_counts)

    def aggregate_history(self, topic: Optional[str] = None) -> list[WindowAggregate]:
        if topic:
            return [a for a in self._aggregate_history if a.topic == topic]
        return list(self._aggregate_history)

    def report(self, group: str = "default"):
        print("\n" + "=" * 60)
        print("IOTSTREAM OBSERVABILITY REPORT")
        print("=" * 60)
        print(f"Total messages in log : {self._log.total_messages}")
        print(f"Dead-letter queue     : {self.dlq_size()} entries")
        print(f"Ingestion counts      : {self.ingestion_counts()}")
        lag = self.consumer_lag(group)
        total = sum(lag.values())
        print(f"Consumer lag [{group}]  : {total} msgs total across {self._log.n} partitions")
        print(f"Aggregates recorded   : {len(self._aggregate_history)}")
        print("=" * 60 + "\n")


class Consumer:
    """
    Named consumer that reads from the log at its own pace.
    Supports real-time consumption and historical replay.
    """

    def __init__(self, group: str, log: PartitionedLog,
                 on_message: Optional[Callable[[StreamMessage], None]] = None):
        self.group      = group
        self._log       = log
        self._on_message = on_message

    def poll(self, max_msgs: int = 100) -> list[StreamMessage]:
        batch = self._log.read_all(self.group, max_msgs)
        msgs  = [msg for _, msg in batch]
        if self._on_message:
            for m in msgs:
                self._on_message(m)
        return msgs

    def replay(self, partition: int, from_offset: int = 0) -> list[StreamMessage]:
        entries = self._log.replay_from(partition, from_offset)
        return [msg for _, msg in entries]

    def lag(self) -> int:
        return self._log.total_lag(self.group)


class IngestGateway:
    """
    Entry point for all producers.
    Applies rate limiting, schema validation, then commits to the log.
    """

    def __init__(self,
                 log:      PartitionedLog,
                 registry: SchemaRegistry,
                 limiter:  TokenBucketRateLimiter,
                 obs:      ObservabilityLayer):
        self._log      = log
        self._registry = registry
        self._limiter  = limiter
        self._obs      = obs

    def publish(self, msg: StreamMessage) -> tuple[bool, str]:
        """
        Attempt to publish a message.
        Returns (accepted: bool, reason: str).
        """
        now_ns = msg.timestamp_ns or time.time_ns()

        # Rate check
        if not self._limiter.allow(msg.producer_id, msg.topic, now_ns):
            retry_ms = self._limiter.retry_after_ms(msg.producer_id, msg.topic)
            return False, f"rate limited, retry after {retry_ms:.1f}ms"

        # Schema check
        if not self._registry.validate(msg):
            return False, "schema validation failed (see DLQ)"

        # Commit to log
        pid, seq = self._log.append(msg)
        self._obs.record_ingestion(msg.topic)
        return True, f"committed to partition={pid} seq={seq}"


def run_demo():
    print("=" * 60)
    print("IoTStream Demo")
    print("=" * 60)

    # --- Setup ---
    registry = SchemaRegistry()
    registry.register("sensor/temperature", {"signal_dim": 3, "version": 1})
    registry.register("sensor/vibration",   {"signal_dim": 4, "version": 1})

    limiter = TokenBucketRateLimiter(rate=10.0, burst=20)
    log     = PartitionedLog(n_partitions=4)
    obs     = ObservabilityLayer(log, registry)
    gateway = IngestGateway(log, registry, limiter, obs)

    # Stream engine
    tumbling = TumblingWindowAggregator(window_size=5)
    sliding  = SlidingWindowAggregator(window_size=4, step=2)
    alert_engine = AlertEngine()
    alert_engine.add_rule(AlertRule(
        name="high_temp", topic="sensor/temperature",
        field="mean", operator="gt", threshold=75.0, dim_index=0
    ))

    # Consumers
    analytics = Consumer("analytics", log)
    audit     = Consumer("audit",     log)

    print("\n--- Publishing valid messages ---")
    base_ts = time.time_ns()
    devices = ["device-A", "device-B", "device-C"]

    for i in range(15):
        device = devices[i % len(devices)]
        temp   = 60.0 + i * 2.5 + np.random.randn() * 2
        msg = StreamMessage(
            topic          = "sensor/temperature",
            payload        = np.array([temp, temp - 5, temp + 3]),
            producer_id    = device,
            timestamp_ns   = base_ts + i * 100_000_000,
            schema_version = 1,
        )
        ok, reason = gateway.publish(msg)
        print(f"  [{device}] temp={temp:.1f} -> {reason}")

        # Feed stream engine
        agg = tumbling.push(msg)
        if agg:
            obs.record_aggregate(agg)
            print(f"  [Window] {agg}")
            fired = alert_engine.evaluate(agg)
            for alert in fired:
                print(f"  {alert}")

    print("\n--- Publishing invalid messages (schema violations) ---")
    bad_msgs = [
        StreamMessage("sensor/temperature", np.array([22.0]),        "device-X", time.time_ns(), 1),
        StreamMessage("sensor/unknown",     np.array([1.0, 2.0]),    "device-Y", time.time_ns(), 1),
        StreamMessage("sensor/temperature", np.array([1,2,3]),       "device-Z", time.time_ns(), 2),
    ]
    for msg in bad_msgs:
        ok, reason = gateway.publish(msg)
        print(f"  [{msg.producer_id}] topic={msg.topic} -> {reason}")

    print("\n--- Consumer polling ---")
    msgs = analytics.poll()
    print(f"  analytics consumer received {len(msgs)} messages")
    print(f"  analytics lag after poll: {analytics.lag()}")
    print(f"  audit lag (has not polled): {audit.lag()}")

    print("\n--- Replay from partition 0, offset 0 ---")
    replayed = analytics.replay(partition=0, from_offset=0)
    print(f"  Replayed {len(replayed)} messages from partition 0")
    for m in replayed:
        print(f"    seq={m.sequence} producer={m.producer_id} payload={m.payload}")

    print("\n--- Sliding window over vibration data ---")
    for i in range(8):
        vmsg = StreamMessage(
            topic          = "sensor/vibration",
            payload        = np.array([0.1 * i, 0.2 * i, 0.05 * i, 0.15 * i]),
            producer_id    = "device-A",
            timestamp_ns   = base_ts + i * 50_000_000,
            schema_version = 1,
        )
        gateway.publish(vmsg)
        agg = sliding.push(vmsg)
        if agg:
            obs.record_aggregate(agg)
            print(f"  [Sliding] {agg}")

    obs.report("analytics")

    if alert_engine.alerts:
        print(f"Total alerts fired: {len(alert_engine.alerts)}")
        for a in alert_engine.alerts:
            print(f"  {a}")
    else:
        print("No alerts fired.")


if __name__ == "__main__":
    run_demo()
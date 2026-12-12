"""Message brokers behind one interface.

* FileBroker  - a miniature Kafka on the local disk: topics, partitions, append-only logs,
                offset index. Works across processes, needs no infrastructure.
* KafkaBroker - real Kafka / Redpanda (pip install 'pipeforge[kafka]').

Consumers pass explicit offsets to `read`: offset ownership stays with the consumer's own
checkpoint, which is what makes exactly-once state updates possible.
"""
from __future__ import annotations

import fcntl
import json
import os
import struct
import time
import zlib
from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

from ..errors import ConfigError


@dataclass
class Message:
    topic: str
    partition: int
    offset: int
    key: Optional[str]
    value: Any            # parsed JSON, or None when the payload is not valid JSON
    timestamp: int        # broker append time, epoch ms
    raw: Optional[str] = None


class Broker(ABC):
    @abstractmethod
    def produce(self, topic: str, value: Any, key: Optional[str] = None) -> None: ...

    @abstractmethod
    def read(self, topic: str, offsets: dict[int, int], max_messages: int = 1000, timeout: float = 1.0) -> list[Message]:
        """Read up to max_messages starting at offsets[partition] (default 0 = beginning)."""

    @abstractmethod
    def end_offsets(self, topic: str) -> dict[int, int]: ...

    def flush(self) -> None:
        pass

    def close(self) -> None:
        pass


class FileBroker(Broker):
    def __init__(self, path: str | Path, partitions: int = 3):
        self.root = Path(path)
        self.default_partitions = partitions
        self._rr = 0

    def _topic(self, topic: str, create: bool = False) -> tuple[Path, int]:
        d = self.root / topic
        meta = d / "meta.json"
        if not meta.exists():
            if not create:
                return d, 0
            d.mkdir(parents=True, exist_ok=True)
            try:
                with open(meta, "x") as f:
                    json.dump({"partitions": self.default_partitions}, f)
            except FileExistsError:
                pass
        return d, json.loads(meta.read_text())["partitions"]

    def produce(self, topic, value, key=None):
        d, n = self._topic(topic, create=True)
        if key is not None:
            part = zlib.crc32(str(key).encode()) % n      # same key -> same partition -> ordering per key
        else:
            self._rr = (self._rr + 1) % n
            part = self._rr
        payload = value if isinstance(value, str) else json.dumps(value, default=str)
        line = json.dumps({"k": key, "t": int(time.time() * 1000), "v": payload}).encode() + b"\n"
        with open(d / f"p{part}.log", "ab") as log:
            fcntl.flock(log, fcntl.LOCK_EX)
            try:
                pos = log.seek(0, os.SEEK_END)
                log.write(line)
                log.flush()
                with open(d / f"p{part}.idx", "ab") as idx:
                    idx.write(struct.pack("<Q", pos))
            finally:
                fcntl.flock(log, fcntl.LOCK_UN)

    def end_offsets(self, topic):
        d, n = self._topic(topic)
        return {p: (os.path.getsize(d / f"p{p}.idx") // 8 if (d / f"p{p}.idx").exists() else 0) for p in range(n)}

    def _read_once(self, topic, offsets, max_messages):
        d, n = self._topic(topic)
        out: list[Message] = []
        ends = self.end_offsets(topic)
        for p in range(n):
            off = offsets.get(p, 0)
            quota = max(1, max_messages // max(n, 1))
            if off >= ends.get(p, 0):
                continue
            with open(d / f"p{p}.idx", "rb") as idx:
                idx.seek(off * 8)
                pos = struct.unpack("<Q", idx.read(8))[0]
            with open(d / f"p{p}.log", "rb") as log:
                log.seek(pos)
                for i in range(min(quota, ends[p] - off)):
                    rec = json.loads(log.readline())
                    try:
                        val = json.loads(rec["v"])
                    except (json.JSONDecodeError, TypeError):
                        val = None
                    out.append(Message(topic, p, off + i, rec["k"], val, rec["t"], rec["v"]))
        return out

    def read(self, topic, offsets, max_messages=1000, timeout=1.0):
        deadline = time.time() + timeout
        while True:
            msgs = self._read_once(topic, offsets, max_messages)
            if msgs or time.time() >= deadline:
                return msgs
            time.sleep(min(0.1, max(0.0, deadline - time.time())))


class KafkaBroker(Broker):
    def __init__(self, bootstrap: str = "localhost:19092", **options):
        try:
            from kafka import KafkaConsumer, KafkaProducer
        except ImportError as e:  # pragma: no cover
            raise ConfigError("Kafka support needs: pip install 'pipeforge[kafka]'") from e
        self._producer_cls, self._consumer_cls = KafkaProducer, KafkaConsumer
        self.bootstrap, self.options = bootstrap, options
        self._producer = self._consumer = None

    @property
    def producer(self):
        if self._producer is None:
            self._producer = self._producer_cls(bootstrap_servers=self.bootstrap, linger_ms=20, acks="all", **self.options)
        return self._producer

    @property
    def consumer(self):
        if self._consumer is None:
            self._consumer = self._consumer_cls(bootstrap_servers=self.bootstrap, enable_auto_commit=False, **self.options)
        return self._consumer

    def produce(self, topic, value, key=None):
        payload = value if isinstance(value, str) else json.dumps(value, default=str)
        self.producer.send(topic, value=payload.encode(), key=str(key).encode() if key is not None else None)

    def flush(self):
        if self._producer is not None:
            self._producer.flush()

    def _tps(self, topic):
        from kafka import TopicPartition
        parts = self.consumer.partitions_for_topic(topic) or set()
        return [TopicPartition(topic, p) for p in sorted(parts)]

    def end_offsets(self, topic):
        tps = self._tps(topic)
        return {tp.partition: off for tp, off in self.consumer.end_offsets(tps).items()} if tps else {}

    def read(self, topic, offsets, max_messages=1000, timeout=1.0):
        tps = self._tps(topic)
        if not tps:
            time.sleep(timeout)
            return []
        self.consumer.assign(tps)
        for tp in tps:
            if tp.partition in offsets:
                self.consumer.seek(tp, offsets[tp.partition])
            else:
                self.consumer.seek_to_beginning(tp)
        polled = self.consumer.poll(timeout_ms=int(timeout * 1000), max_records=max_messages)
        out = []
        for tp, records in polled.items():
            for r in records:
                raw = r.value.decode(errors="replace") if r.value is not None else None
                try:
                    val = json.loads(raw) if raw is not None else None
                except json.JSONDecodeError:
                    val = None
                out.append(Message(topic, tp.partition, r.offset, r.key.decode() if r.key else None, val, r.timestamp, raw))
        return out

    def close(self):
        for c in (self._producer, self._consumer):
            if c is not None:
                c.close()


def create_broker(conf: Optional[dict], base_dir: Path | str = ".") -> Broker:
    conf = dict(conf or {"type": "file"})
    kind = conf.pop("type", "file")
    if kind == "file":
        path = Path(conf.pop("path", ".pipeforge/broker"))
        if not path.is_absolute():
            path = Path(base_dir) / path
        return FileBroker(path, **conf)
    if kind == "kafka":
        return KafkaBroker(**conf)
    raise ConfigError(f"Unknown broker type '{kind}' (file | kafka)")

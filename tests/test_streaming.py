import textwrap

import pytest

from pipeforge.catalog import open_lake
from pipeforge.streaming.broker import FileBroker
from pipeforge.streaming.job import StreamJob, load_stream_config
from pipeforge.streaming.producer import produce_events

STREAM = """
name: clicks
kind: stream
broker: {type: file, path: broker}
source: {topic: clicks, max_batch: 700, poll_interval: 0.05}
event_time: ts
watermark: 10s
checks:
  - {type: not_null, column: user_id}
raw_sink: {path: lake/bronze/clicks/events, partition_by: [event_date]}
windows:
  - name: views_1m
    size: 1m
    group_by: [page]
    metrics: {views: COUNT(*), users: COUNT(DISTINCT user_id)}
    alert: {where: "views > 0", topic: alerts}
"""
T0 = 1_750_000_000_000   # fixed epoch ms so the test is deterministic


def job(tmp_path):
    f = tmp_path / "stream.yml"
    f.write_text(textwrap.dedent(STREAM))
    return StreamJob(load_stream_config(f))


def lake_scalar(tmp_path, sql):
    engine, _ = open_lake(tmp_path / "lake")
    try:
        return engine.scalar(sql)
    finally:
        engine.close()


def test_file_broker_partitions_and_offsets(tmp_path):
    b = FileBroker(tmp_path / "b", partitions=3)
    for i in range(30):
        b.produce("t", {"i": i}, key=str(i % 5))
    b.produce("t", "{not json")
    assert sum(b.end_offsets("t").values()) == 31
    msgs = b.read("t", {}, max_messages=1000, timeout=0)
    assert len(msgs) == 31 and sum(m.value is None for m in msgs) == 1
    by_key = {}
    for m in msgs:
        if m.key is not None:
            by_key.setdefault(m.key, set()).add(m.partition)
            assert m.offset == [x for x in msgs if x.partition == m.partition].index(m)   # dense, ordered offsets
    assert all(len(p) == 1 for p in by_key.values())                 # a key always lands in one partition
    nxt = {p: 2 for p in range(3)}
    assert len(b.read("t", nxt, 1000, timeout=0)) == sum(max(0, e - 2) for e in b.end_offsets("t").values())   # resume from explicit offsets
    assert b.read("t", b.end_offsets("t"), 10, timeout=0) == []


def test_stream_end_to_end_reconciles(tmp_path):
    broker = FileBroker(tmp_path / "broker")
    produce_events(broker, "clicks", total=4000, rate=0, seed=1, start_ms=T0, virtual_rate=20)   # 200 s of event time
    j = job(tmp_path)
    totals = j.run(idle_exit=True, drain=True)
    j.close()
    assert totals["rows_in"] == 4000 and totals["batches"] >= 5
    assert totals["rows_ok"] + totals["rows_dead"] == 4000 and totals["rows_dead"] > 0 and totals["rows_late"] > 0
    raw = lake_scalar(tmp_path, "SELECT COUNT(*) FROM bronze.events")
    counted = lake_scalar(tmp_path, "SELECT SUM(views) FROM gold.views_1m")
    assert raw == totals["rows_ok"]                                   # every valid event landed exactly once
    assert counted == totals["rows_ok"] - totals["rows_late"]         # every on-time event counted exactly once
    assert lake_scalar(tmp_path, "SELECT COUNT(*) FROM (SELECT window_start, page FROM gold.views_1m GROUP BY 1, 2 HAVING COUNT(*) > 1)") == 0
    assert sum(broker.end_offsets("alerts").values()) > 0
    dlq = list((tmp_path / "lake" / "quarantine" / "clicks" / "dead_letter").glob("*.json"))
    assert dlq


def test_stream_crash_recovery_is_exactly_once(tmp_path, monkeypatch):
    broker = FileBroker(tmp_path / "broker")
    produce_events(broker, "clicks", total=3000, rate=0, seed=2, start_ms=T0, virtual_rate=20)
    j = job(tmp_path)
    j.run(max_batches=2)
    committed = dict(j.offsets())

    def boom(*a, **k):
        raise RuntimeError("simulated crash after the raw sink was written")
    monkeypatch.setattr(j, "_feed_window", boom)
    with pytest.raises(RuntimeError):
        j.run(max_batches=1)
    assert j.offsets() == committed                                   # transaction rolled back, offsets untouched
    j.close()
    monkeypatch.undo()

    j2 = job(tmp_path)                                                # "restart the process"
    totals = j2.run(idle_exit=True, drain=True)
    j2.close()
    ok = lake_scalar(tmp_path, "SELECT COUNT(*) FROM bronze.events")
    dup = lake_scalar(tmp_path, "SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM bronze.events")
    assert dup == 0 and totals["rows_in"] == 3000 - sum(committed.values())
    late = j2.store.query("SELECT SUM(rows_late) n FROM stream_batches")[0]["n"]
    assert lake_scalar(tmp_path, "SELECT SUM(views) FROM gold.views_1m") == ok - late


def test_topic_source_and_sink_in_batch_pipeline(make, tmp_path):
    text = """
    name: topics
    steps:
      - {id: src, type: source.inline, rows: [{id: 1, v: "a"}, {id: 2, v: "b"}]}
      - {id: pub, type: sink.topic, input: src, topic: things, key: id, broker: {type: file, path: broker}}
      - {id: sub, type: source.topic, inputs: [pub], topic: things, broker: {type: file, path: broker}, timeout: 0}
    """
    r = make(text)
    res = r.run()
    assert res.ok and res.step("sub")["rows"] == 2
    res2 = make(text).run()                                           # 2 more published, only the 2 new ones consumed
    assert res2.step("sub")["metrics"]["messages"] == 2


def test_stream_state_is_bound_to_its_broker(tmp_path):
    from pipeforge.errors import ConfigError
    job(tmp_path).close()
    f = tmp_path / "stream.yml"
    f.write_text(f.read_text().replace("path: broker", "path: other_broker"))
    with pytest.raises(ConfigError, match="different broker"):
        StreamJob(load_stream_config(f))

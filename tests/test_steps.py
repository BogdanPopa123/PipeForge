import json
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

from conftest import rows


def test_quality_severities_and_quarantine(make, tmp_path):
    r = make("""
    name: q
    steps:
      - {id: ref, type: source.inline, rows: [{code: "A"}, {code: "B"}]}
      - id: t
        type: source.inline
        rows:
          - {id: 1, code: "A", amount: 5, email: "a@x.com"}
          - {id: 2, code: "Z", amount: 7, email: "bad"}
          - {id: 3, code: "B", amount: -1, email: "c@x.com"}
          - {id: 4, code: "B", amount: null, email: "d@x.com"}
        checks:
          - {type: unique, column: id}
          - {type: row_count, min: 1, max: 10}
          - {type: schema, columns: {id: BIGINT, amount: DOUBLE}}
          - {type: range, column: amount, min: 0, severity: quarantine}
          - {type: not_null, column: amount, severity: quarantine}
          - {type: relationship, column: code, to: ref, field: code, severity: warn}
          - {type: regex, column: email, pattern: "^[^@]+@[^@]+$", severity: warn}
          - {type: accepted_values, column: code, values: [A, B, Z]}
          - {type: expression, expr: "id > 0"}
          - {type: sql, query: "SELECT COUNT(*) FROM {table} WHERE id > 100"}
    """)
    res = r.run()
    assert res.ok
    assert [x["id"] for x in rows(r, "t")] == [1, 2]                 # rows 3, 4 quarantined
    assert res.step("t")["metrics"]["quarantined_rows"] == 2
    assert (tmp_path / "lake" / "quarantine" / "q" / "t").is_dir()
    checks = {c["check_name"]: c for c in r.store.checks(res.run_id)}
    assert checks["relationship(code)"]["passed"] == 0 and checks["relationship(code)"]["failed_rows"] == 1
    assert checks["regex(email)"]["failed_rows"] == 1 and checks["unique(id)"]["passed"] == 1


def test_failing_check_fails_step_and_tolerance(make):
    text = """
    name: qf
    steps:
      - id: t
        type: source.inline
        rows: [{v: 1}, {v: 2}, {v: 3}, {v: null}]
        checks: [{type: not_null, column: v, max_failed_pct: %d}]
    """
    res = make(text % 0).run()
    assert not res.ok and "CheckFailed" in res.step("t")["error"]
    assert make(text % 30).run().ok                                    # 25% bad rows tolerated


def test_clean_dedupe_join_union_mask(make):
    r = make("""
    name: tr
    steps:
      - id: raw
        type: source.inline
        rows:
          - {"Order ID": 1, "Customer Name": "  Ann ", "Status": "DONE ", "Amount": "10.5", "updated": 1}
          - {"Order ID": 1, "Customer Name": "Ann", "Status": "done", "Amount": "11.5", "updated": 2}
          - {"Order ID": 2, "Customer Name": "", "Status": "N/A", "Amount": "x", "updated": 1}
      - id: clean
        type: transform.clean
        input: raw
        lower: [status]
        null_values: ["n/a", "N/A"]
        cast: {amount: DOUBLE}
        fill: {customer_name: unknown}
        dedupe: [order_id]
        order_by: updated DESC
      - {id: names, type: source.inline, rows: [{order_id: 1, tier: gold}]}
      - {id: joined, type: transform.join, left: clean, right: names, on: [order_id], how: left}
      - {id: combined, type: transform.union, inputs: [clean, joined]}
      - {id: masked, type: transform.mask, input: clean, columns: {customer_name: hash, status: redact, updated: drop}}
    """)
    assert r.run().ok
    c = rows(r, "clean", "order_id")
    assert c[0] == {"order_id": 1, "customer_name": "Ann", "status": "done", "amount": 11.5, "updated": 2}
    assert c[1]["customer_name"] == "unknown" and c[1]["status"] is None and c[1]["amount"] is None
    assert [x["tier"] for x in rows(r, "joined", "order_id")] == ["gold", None]
    assert len(rows(r, "combined")) == 4
    m = rows(r, "masked", "order_id")
    assert len(m[0]["customer_name"]) == 64 and m[0]["status"] == "***" and "updated" not in m[0]


def test_sessionize(make):
    r = make("""
    name: sess
    steps:
      - id: ev
        type: source.inline
        rows:
          - {u: 1, ts: "2025-01-01 10:00:00"}
          - {u: 1, ts: "2025-01-01 10:10:00"}
          - {u: 1, ts: "2025-01-01 12:00:00"}
          - {u: 2, ts: "2025-01-01 10:05:00"}
      - {id: s, type: transform.sessionize, input: ev, user: u, ts: ts, gap: 30m}
    """)
    assert r.run().ok
    assert [x["session_id"] for x in rows(r, "s", "u, ts")] == ["1-1", "1-1", "1-2", "2-1"]


def test_scd2_keeps_history(make):
    text = """
    name: dim
    steps:
      - {id: src, type: source.inline, rows: %s}
      - {id: hist, type: transform.scd2, input: src, layer: silver, keys: [id], track: [city]}
    """
    v1 = '[{id: 1, city: "A"}, {id: 2, city: "B"}]'
    v2 = '[{id: 1, city: "A"}, {id: 2, city: "C"}, {id: 3, city: "D"}]'
    assert make(text % v1).run().ok
    r = make(text % v2)
    res = r.run()
    assert res.step("hist")["metrics"] == {"new_versions": 2, "closed_versions": 1}
    h = rows(r, "hist", "id, valid_from, is_current")
    assert [(x["id"], x["city"], x["is_current"]) for x in h] == [(1, "A", True), (2, "B", False), (2, "C", True), (3, "D", True)]
    assert h[1]["valid_to"] is not None
    res3 = make(text % v2).run()                                       # no change -> no new versions
    assert res3.step("hist")["metrics"]["new_versions"] == 0


def test_sink_modes_merge_append_partition(make, tmp_path):
    text = """
    name: sinks
    steps:
      - {id: src, type: source.inline, rows: %s}
      - {id: up, type: sink.parquet, input: src, path: out/upsert, mode: merge, keys: [id]}
      - {id: ap, type: sink.parquet, input: src, path: out/append, mode: append, partition_by: [grp]}
    """
    assert make(text % '[{id: 1, v: "a", grp: "x"}, {id: 2, v: "b", grp: "y"}]').run().ok
    r = make(text % '[{id: 2, v: "B2", grp: "y"}, {id: 3, v: "c", grp: "y"}]')
    assert r.run().ok
    e = r.engine
    e.read_files("u", "parquet", str(tmp_path / "out/upsert"))
    assert e.query("SELECT id, v FROM u ORDER BY id") == [{"id": 1, "v": "a"}, {"id": 2, "v": "B2"}, {"id": 3, "v": "c"}]
    e.read_files("a", "parquet", str(tmp_path / "out/append"))
    assert e.count("a") == 4 and (tmp_path / "out/append/grp=y").is_dir()


def test_database_roundtrip_and_incremental(make, tmp_path):
    db = tmp_path / "app.db"
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE events (id INTEGER, updated_at TEXT)")
    con.executemany("INSERT INTO events VALUES (?, ?)", [(1, "2025-01-01"), (2, "2025-01-02")])
    con.commit()
    text = f"""
    name: dbp
    steps:
      - {{id: ev, type: source.database, connection: "{db}", table: events, incremental: {{column: updated_at}}}}
      - {{id: load, type: sink.database, input: ev, connection: wh/warehouse.db, table: events_copy, mode: append}}
    """
    r1 = make(text)
    assert r1.run().step("ev")["rows"] == 2
    con.execute("INSERT INTO events VALUES (3, '2025-01-03')")
    con.commit()
    con.close()
    res = make(text).run()
    assert res.step("ev")["rows"] == 1                                 # only rows newer than the watermark
    assert res.step("ev")["metrics"]["watermark_before"] == "2025-01-02"
    out = sqlite3.connect(tmp_path / "wh" / "warehouse.db")
    assert out.execute("SELECT COUNT(*) FROM events_copy").fetchone()[0] == 3


def test_http_source_with_pagination(make):
    data = [{"id": i, "user": {"name": f"u{i}"}} for i in range(1, 8)]

    class H(BaseHTTPRequestHandler):
        def do_GET(self):
            from urllib.parse import parse_qs, urlparse
            q = parse_qs(urlparse(self.path).query)
            page, size = int(q["page"][0]), int(q["per_page"][0])
            body = json.dumps({"data": {"items": data[(page - 1) * size: page * size]}}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass

    srv = HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        r = make(f"""
        name: api
        steps:
          - id: users
            type: source.http
            url: http://127.0.0.1:{srv.server_port}/users
            records_path: data.items
            pagination: {{type: page, param: page, size_param: per_page, size: 3}}
        """)
        res = r.run()
        assert res.ok and res.step("users")["rows"] == 7 and res.step("users")["metrics"]["pages"] == 3
        assert rows(r, "users", "id")[0] == {"id": 1, "user_name": "u1"}
    finally:
        srv.shutdown()


def test_ml_train_predict_anomaly_cluster(make, tmp_path):
    r = make("""
    name: mlp
    steps:
      - {id: orders, type: source.generate, dataset: ecommerce.orders, rows: 6000, dirty: false}
      - {id: products, type: source.generate, dataset: ecommerce.products}
      - id: feats
        type: transform.sql
        sql: |
          SELECT o.quantity, o.unit_price, o.payment_method, p.category,
                 CASE WHEN o.status = 'returned' THEN 1 ELSE 0 END AS is_returned
          FROM orders o JOIN products p USING (product_id)
      - {id: model, type: ml.train, input: feats, name: ret, target: is_returned, model: gradient_boosting}
      - {id: scored, type: ml.predict, inputs: [feats, model], model: ret}
      - {id: odd, type: ml.anomaly, input: feats, columns: [quantity, unit_price], contamination: 0.01}
      - {id: seg, type: ml.cluster, input: feats, columns: [quantity, unit_price], k: 3}
    """)
    res = r.run()
    assert res.ok
    m = res.step("model")["metrics"]
    assert m["roc_auc"] > 0.6 and m["version"] == 1                    # the generator plants a real signal
    assert (tmp_path / "models" / "ret" / "v1" / "model.joblib").exists()
    s = rows(r, "scored")
    assert len(s) == 6000 and 0 <= s[0]["prediction_proba"] <= 1
    assert 30 <= res.step("odd")["metrics"]["anomalies"] <= 90
    assert {x["cluster"] for x in rows(r, "seg")} == {0, 1, 2}


def test_database_url_translation():
    from pipeforge.engines.duckdb_engine import DuckDBEngine as E
    assert E._attach_sql("mysql://u:p%40ss@db.host:3307/shop", "src", True) == \
        "ATTACH 'host=db.host port=3307 user=u password=p@ss database=shop' AS src (TYPE mysql, READ_ONLY)"
    assert E._attach_sql("postgres://u:p@h/db", "dst", False) == "ATTACH 'postgres://u:p@h/db' AS dst (TYPE postgres)"
    assert "TYPE sqlite" in E._attach_sql("sqlite:///x/app.db", "src", True)


def test_incremental_file_source(make, tmp_path):
    d = tmp_path / "in"
    d.mkdir()
    (d / "a.csv").write_text("id,ts\n1,2025-01-01\n2,2025-01-02\n")
    text = """
    name: inc
    steps:
      - {id: ev, type: source.csv, path: in, incremental: {column: ts}}
      - {id: out, type: sink.parquet, input: ev, path: out/events, mode: append}
    """
    assert make(text).run().step("ev")["rows"] == 2
    (d / "b.csv").write_text("id,ts\n2,2025-01-02\n3,2025-01-03\n")
    res = make(text).run()
    assert res.step("ev")["rows"] == 1                                # only rows newer than the stored watermark
    r = make(text)
    r.engine.read_files("o", "parquet", str(tmp_path / "out/events"))
    assert r.engine.query("SELECT COUNT(*) AS n FROM o") == [{"n": 3}]

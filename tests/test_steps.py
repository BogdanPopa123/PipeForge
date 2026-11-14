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


def test_clean_dedupe_join_union(make):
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
    """)
    assert r.run().ok
    c = rows(r, "clean", "order_id")
    assert c[0] == {"order_id": 1, "customer_name": "Ann", "status": "done", "amount": 11.5, "updated": 2}
    assert c[1]["customer_name"] == "unknown" and c[1]["status"] is None and c[1]["amount"] is None
    assert [x["tier"] for x in rows(r, "joined", "order_id")] == ["gold", None]
    assert len(rows(r, "combined")) == 4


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

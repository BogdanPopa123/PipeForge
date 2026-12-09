import textwrap

import pytest

from pipeforge import load_config
from pipeforge.config import interpolate
from pipeforge.dag import topo_levels
from pipeforge.errors import ConfigError
from pipeforge.utils import parse_duration, snake_case

from conftest import rows

BASIC = """
name: basic
vars: {min_amount: 15}
steps:
  - id: src
    type: source.inline
    rows:
      - {id: 1, amount: 10.0, city: "A"}
      - {id: 2, amount: 20.0, city: "B"}
      - {id: 3, amount: 30.0, city: "B"}
  - id: big
    type: transform.sql
    layer: silver
    sql: SELECT * FROM src WHERE amount > ${min_amount}
  - id: by_city
    type: transform.aggregate
    input: big
    layer: gold
    group_by: [city]
    metrics: {total: SUM(amount), n: COUNT(*)}
  - id: out
    type: sink.parquet
    input: by_city
    path: out/by_city
"""


def test_utils():
    assert parse_duration("5m") == 300 and parse_duration("250ms") == 0.25 and parse_duration(3) == 3
    assert snake_case("Customer ID") == "customer_id" and snake_case("orderTS") == "order_ts" and snake_case("1x") == "c_1x"


def test_interpolation(monkeypatch):
    monkeypatch.setenv("PF_T", "secret")
    v = {"a": 1, "b": {"c": "x"}}
    assert interpolate("${a}", v) == 1                      # whole-string token keeps its type
    assert interpolate("n=${a}-${b.c}-${env:PF_T}-${env:NOPE:dflt}", v) == "n=1-x-secret-dflt"
    with pytest.raises(ConfigError):
        interpolate("${missing}", v)


def test_shorthand_and_dag_inference(make):
    r = make(BASIC)
    assert r.cfg.step("src").params["rows"][0]["id"] == 1   # unknown keys become params
    assert r.deps == {"src": [], "big": ["src"], "by_city": ["big"], "out": ["by_city"]}
    assert topo_levels(r.deps) == [["src"], ["big"], ["by_city"], ["out"]]


def test_config_errors(tmp_path):
    def load(text):
        f = tmp_path / "p.yml"
        f.write_text(textwrap.dedent(text))
        cfg = load_config(f)
        from pipeforge import Runner
        return Runner(cfg)
    with pytest.raises(ConfigError, match="Did you mean"):
        load("name: x\nsteps:\n  - {id: a, type: source.inlin, rows: []}")
    with pytest.raises(ConfigError, match="duplicate"):
        load("name: x\nsteps:\n  - {id: a, type: source.inline}\n  - {id: a, type: source.inline}")
    with pytest.raises(ConfigError, match="cycle"):
        load("name: x\nsteps:\n  - {id: a, type: transform.sql, sql: 'select * from b'}\n  - {id: b, type: transform.sql, sql: 'select * from a'}")
    with pytest.raises(ConfigError, match="reserved SQL keyword"):
        load("name: x\nsteps:\n  - {id: order, type: source.inline}")
    with pytest.raises(ConfigError, match="unknown"):
        load("name: x\nsteps:\n  - {id: a, type: transform.sql, input: nope, sql: 'select 1'}")


def test_run_cache_and_invalidation(make, tmp_path):
    r = make(BASIC)
    res = r.run()
    assert res.ok and [s["status"] for s in res.steps] == ["success"] * 4
    assert rows(r, "by_city") == [{"city": "B", "total": 50.0, "n": 2}]
    assert list((tmp_path / "out" / "by_city").glob("*.parquet"))
    assert (tmp_path / "lake" / "gold" / "basic" / "by_city").is_dir()

    res2 = make(BASIC).run()                                 # nothing changed -> everything from cache
    assert [s["status"] for s in res2.steps] == ["cached"] * 4

    r3 = make(BASIC, min_amount=5)                           # variable change invalidates only downstream of `big`
    res3 = r3.run()
    assert {s["step_id"]: s["status"] for s in res3.steps} == {"src": "cached", "big": "success", "by_city": "success", "out": "success"}
    assert rows(r3, "by_city") == [{"city": "A", "total": 10.0, "n": 1}, {"city": "B", "total": 50.0, "n": 2}]

    res4 = make(BASIC, min_amount=5).run(full_refresh=True)
    assert [s["status"] for s in res4.steps] == ["success"] * 4


def test_failure_isolation_and_resume(make):
    text = """
    name: resume
    steps:
      - {id: a, type: source.inline, rows: [{x: 1}, {x: 2}]}
      - {id: bad, type: transform.sql, sql: "SELECT x / %s AS y FROM a"}
      - {id: after_bad, type: transform.sql, sql: "SELECT * FROM bad"}
      - {id: independent, type: transform.sql, sql: "SELECT x * 2 AS z FROM a"}
    """
    res = make(text % "nonexistent_column").run()
    st = {s["step_id"]: s["status"] for s in res.steps}
    assert not res.ok and st == {"a": "success", "bad": "failed", "after_bad": "skipped", "independent": "success"}
    res2 = make(text % "2").run(resume=True)                 # fixed: only the broken branch is executed
    st2 = {s["step_id"]: s["status"] for s in res2.steps}
    assert res2.ok and st2 == {"a": "cached", "bad": "success", "after_bad": "success", "independent": "cached"}


def test_select_runs_only_ancestors(make):
    res = make(BASIC).run(select=["big"])
    assert [s["step_id"] for s in res.steps] == ["src", "big"]


def test_retries_and_python_steps(make, tmp_path):
    (tmp_path / "funcs.py").write_text(textwrap.dedent("""
        import pandas as pd
        calls = {"n": 0}
        def flaky():
            calls["n"] += 1
            if calls["n"] < 3:
                raise RuntimeError("temporary outage")
            return pd.DataFrame({"v": [1, 2, 3]})
        def double(df, factor=2):
            return df.assign(v=df.v * factor)
    """))
    r = make("""
    name: py
    steps:
      - {id: src, type: source.python, callable: "funcs.py:flaky", retries: 3, retry_delay: 0.01}
      - {id: dbl, type: transform.python, input: src, callable: "funcs.py:double", kwargs: {factor: 10}}
    """)
    res = r.run()
    assert res.ok and res.step("src")["attempts"] == 3
    assert [x["v"] for x in rows(r, "dbl")] == [10, 20, 30]


def test_plugins_autoload(make, tmp_path):
    (tmp_path / "plugins").mkdir()
    (tmp_path / "plugins" / "mine.py").write_text(textwrap.dedent("""
        from pipeforge import step, check
        @step("transform.add_one")
        def add_one(ctx):
            ctx.engine.sql(ctx.out, f"SELECT x + 1 AS x FROM {ctx.input()}")
        @check("is_even")
        def is_even(engine, table, c):
            return {"predicate": f"{c['column']} % 2 <> 0"}
    """))
    r = make("""
    name: plug
    steps:
      - {id: a, type: source.inline, rows: [{x: 1}, {x: 2}]}
      - id: b
        type: transform.add_one
        input: a
        checks: [{type: is_even, column: x, severity: quarantine}]
    """)
    assert r.run().ok and rows(r, "b") == [{"x": 2}]


def test_file_source_cache_follows_data(make, tmp_path):
    (tmp_path / "d.csv").write_text("id,v\n1,a\n2,b\n")
    text = """
    name: files
    steps:
      - {id: raw, type: source.file, path: d.csv}
      - {id: n, type: transform.sql, sql: "SELECT COUNT(*) AS n FROM raw"}
    """
    assert make(text).run().step("raw")["status"] == "success"
    assert make(text).run().step("raw")["status"] == "cached"
    (tmp_path / "d.csv").write_text("id,v\n1,a\n2,b\n3,c\n")          # new data arrives -> cache is invalid
    r = make(text)
    assert r.run().step("raw")["status"] == "success" and rows(r, "n") == [{"n": 3}]


def test_retries_with_a_flaky_plugin_step(make, tmp_path):
    (tmp_path / "plugins").mkdir()
    (tmp_path / "plugins" / "flaky.py").write_text(textwrap.dedent("""
        import pandas as pd
        from pipeforge import step
        calls = {"n": 0}
        @step("source.flaky", cacheable=False)
        def flaky(ctx):
            calls["n"] += 1
            if calls["n"] < 3:
                raise RuntimeError("temporary outage")
            ctx.engine.register(ctx.out, pd.DataFrame({"v": [1, 2, 3]}))
    """))
    r = make("""
    name: retry
    steps:
      - {id: src, type: source.flaky, retries: 3, retry_delay: 0.01}
      - {id: dbl, type: transform.sql, sql: "SELECT v * 10 AS v FROM src"}
    """)
    res = r.run()
    assert res.ok and res.step("src")["attempts"] == 3
    assert [x["v"] for x in rows(r, "dbl")] == [10, 20, 30]

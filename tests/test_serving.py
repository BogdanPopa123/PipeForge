
import pytest
from typer.testing import CliRunner

from pipeforge.cli import app as cli
from pipeforge.datagen import write_ecommerce

PIPE = """
name: served
steps:
  - {id: orders, type: source.generate, dataset: ecommerce.orders, rows: 3000, dirty: false}
  - {id: products, type: source.generate, dataset: ecommerce.products}
  - id: sales
    type: transform.sql
    layer: gold
    sql: |
      SELECT p.category, o.payment_method, o.quantity, o.unit_price,
             CASE WHEN o.status = 'returned' THEN 1 ELSE 0 END AS is_returned
      FROM orders o JOIN products p USING (product_id)
    checks: [{type: not_null, column: category}]
  - {id: model, type: ml.train, input: sales, name: ret, target: is_returned, model: linear}
"""


@pytest.fixture
def client(make, tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from pipeforge.serving import api
    assert make(PIPE).run().ok
    monkeypatch.setenv("PF_PROJECT", str(tmp_path))
    monkeypatch.delenv("PF_API_KEY", raising=False)
    api._cache.update(t=0.0, engine=None)
    return TestClient(api.app)


def test_api_tables_query_runs(client):
    assert client.get("/health").json()["status"] == "ok"
    names = [t["qualified"] for t in client.get("/tables").json()]
    assert "gold.sales" in names
    page = client.get("/tables/gold/sales", params={"limit": 5, "category": "books", "order_by": "unit_price:desc"}).json()
    assert len(page["rows"]) == 5 and all(r["category"] == "books" for r in page["rows"]) and page["total"] > 5
    assert page["rows"][0]["unit_price"] >= page["rows"][4]["unit_price"]
    assert client.get("/tables/gold/sales", params={"nope": 1}).status_code == 400
    assert client.get("/tables/gold/missing").status_code == 404
    assert {c["column"] for c in client.get("/tables/gold/sales/schema").json()} >= {"category", "is_returned"}
    assert client.get("/tables/gold/sales/profile").json()[0]["rows"] == 3000
    q = client.post("/query", json={"sql": "SELECT category, COUNT(*) AS n FROM gold.sales GROUP BY 1 ORDER BY 2 DESC"}).json()
    assert q["columns"] == ["category", "n"] and sum(r["n"] for r in q["rows"]) == 3000
    for bad in ["DROP TABLE x", "SELECT 1; SELECT 2", "SELECT * FROM read_csv('/etc/passwd')", "COPY gold.sales TO 'x.csv'"]:
        assert client.post("/query", json={"sql": bad}).status_code == 400
    runs = client.get("/runs").json()
    detail = client.get(f"/runs/{runs[0]['run_id']}").json()
    assert detail["status"] == "success" and len(detail["steps"]) == 4 and detail["checks"][0]["passed"] == 1
    assert client.get("/pipelines").json()[0]["deps"]["sales"] == ["orders", "products"]


def test_api_predict_metrics_auth(client, monkeypatch):
    row = {"category": "fashion", "payment_method": "cash_on_delivery", "quantity": 5, "unit_price": 20.0}
    out = client.post("/predict/ret", json={"rows": [row, {**row, "category": "books", "payment_method": "card", "quantity": 1}]}).json()
    assert out["version"] == 1 and out["probabilities"][0] > out["probabilities"][1]      # learned the planted signal
    assert client.post("/predict/ret", json={"rows": [{"quantity": 1}]}).status_code == 400
    assert client.post("/predict/nope", json={"rows": [row]}).status_code == 404
    text = client.get("/metrics").text
    assert 'pipeforge_run_success{pipeline="served"} 1' in text and 'pipeforge_step_rows{pipeline="served",step="sales"} 3000' in text
    monkeypatch.setenv("PF_API_KEY", "s3cret")
    assert client.get("/tables").status_code == 401
    assert client.get("/tables", headers={"X-API-Key": "s3cret"}).status_code == 200


def test_cli_init_auto_and_reports(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    run = CliRunner()
    assert run.invoke(cli, ["init", "proj"]).exit_code == 0
    monkeypatch.chdir(tmp_path / "proj")
    r = run.invoke(cli, ["run"])
    assert r.exit_code == 0, r.output
    for cmd in (["validate"], ["plan"], ["graph"], ["status"], ["tables"], ["steps"], ["export-airflow"],
                ["report", "-o", "r.html"], ["preview", "pipeline.yml", "top_categories"],
                ["query", "select * from gold.top_categories"]):
        res = run.invoke(cli, cmd)
        assert res.exit_code == 0, f"{cmd}: {res.output}"
    assert "mermaid" in (tmp_path / "proj" / "r.html").read_text()

    monkeypatch.chdir(tmp_path)
    write_ecommerce(tmp_path / "raw", rows=2000)
    assert run.invoke(cli, ["auto", "raw", "-o", "auto/pipeline.yml", "--run"]).exit_code == 0
    text = (tmp_path / "auto" / "pipeline.yml").read_text()
    assert "relationship" in text and "orders_by_" in text and "type: source.json" in text
    assert run.invoke(cli, ["profile", "raw/orders.csv"]).exit_code == 0
    bad = tmp_path / "bad.yml"
    bad.write_text("name: b\nsteps:\n  - {id: a, type: source.csv, path: missing.csv}\n")
    assert run.invoke(cli, ["run", str(bad)]).exit_code == 2


def test_scheduler_and_airflow_export(make, tmp_path):
    from pipeforge.orchestration.airflow import export_airflow
    from pipeforge.orchestration.scheduler import schedule
    r = make(PIPE)
    dag = export_airflow(r.cfg)
    compile(dag, "dag.py", "exec")
    assert "[orders, products] >> sales" in dag and "--select model" in dag
    assert schedule(str(tmp_path / "pipeline.yml"), every="0.01s", max_runs=2) == 2
    assert len(r.store.runs("served")) == 2


def test_dashboard_renders_every_page(make, tmp_path, monkeypatch):
    from streamlit.testing.v1 import AppTest
    from importlib.util import find_spec
    assert make(PIPE).run().ok
    monkeypatch.setenv("PF_PROJECT", str(tmp_path))
    at = AppTest.from_file(find_spec("pipeforge.serving.dashboard").origin, default_timeout=60).run()
    assert not at.exception
    for page in ["Lineage", "Data quality", "Data explorer", "Streaming", "Models"]:
        at.sidebar.radio[0].set_value(page).run()
        assert not at.exception, f"{page}: {at.exception}"

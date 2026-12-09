import shutil
from pathlib import Path

from typer.testing import CliRunner

from pipeforge.cli import app as cli
from pipeforge.datagen import write_ecommerce

EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "ecommerce" / "pipeline.yml"


def test_example_pipeline_end_to_end(tmp_path, monkeypatch):
    shutil.copy(EXAMPLE, tmp_path / "pipeline.yml")
    monkeypatch.chdir(tmp_path)
    write_ecommerce(tmp_path / "data", rows=3000)
    run = CliRunner()
    first = run.invoke(cli, ["run", "pipeline.yml"])
    assert first.exit_code == 0, first.output
    assert (tmp_path / "lake" / "quarantine" / "ecommerce" / "orders").is_dir()          # dirty rows were set aside
    assert list((tmp_path / "exports" / "daily_revenue").glob("*.csv"))
    for cmd in (["validate"], ["plan"], ["graph"], ["status"], ["tables"], ["steps"],
                ["report", "-o", "r.html"], ["preview", "pipeline.yml", "daily_revenue"],
                ["query", "select count(*) as n from gold.top_customers_per_country"],
                ["profile", "data/orders.csv"]):
        res = run.invoke(cli, cmd)
        assert res.exit_code == 0, f"{cmd}: {res.output}"
    assert "mermaid" in (tmp_path / "r.html").read_text()
    from pipeforge import Runner, load_config
    from pipeforge.registry import get_step
    r = Runner(load_config("pipeline.yml"))
    res = r.run()                                                             # second run: restored from the lake
    r.close()
    for s in res.steps:
        expected = "cached" if get_step(s["type"]).cacheable else "success"  # some step types always run, by design
        assert s["status"] == expected, s


def test_cli_reports_failures(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    run = CliRunner()
    (tmp_path / "bad.yml").write_text("name: b\nsteps:\n  - {id: a, type: source.csv, path: missing.csv}\n")
    assert run.invoke(cli, ["run", "bad.yml"]).exit_code == 2                   # step failed
    (tmp_path / "typo.yml").write_text("name: b\nsteps:\n  - {id: a, type: source.csvv, path: x.csv}\n")
    out = run.invoke(cli, ["validate", "typo.yml"])
    assert out.exit_code == 1 and "Did you mean" in out.output

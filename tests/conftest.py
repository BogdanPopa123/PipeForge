import textwrap

import pytest

from pipeforge import Runner, load_config


@pytest.fixture
def make(tmp_path):
    """make(yaml_text) -> Runner for a pipeline file written into a temp project dir."""
    runners = []

    def _make(text: str, name: str = "pipeline.yml", **overrides):
        f = tmp_path / name
        f.write_text(textwrap.dedent(text))
        r = Runner(load_config(f, overrides or None))
        runners.append(r)
        return r

    yield _make
    for r in runners:
        r.close()


def rows(runner, step, order_by="1"):
    return runner.engine.query(f"SELECT * FROM {runner.table(step)} ORDER BY {order_by}")

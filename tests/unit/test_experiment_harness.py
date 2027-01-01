"""Scenario expansion, resume and summary tests."""

import csv
from dataclasses import replace
from pathlib import Path

from experiments.plot import summarize
from experiments.run_all import load_specs, run_grid, run_one


def test_scenarios_expand_and_resume(tmp_path: Path) -> None:
    specs = load_specs(Path("experiments/scenarios.yaml"))
    assert len(specs) == 45
    assert len({s.run_id for s in specs}) == len(specs)
    small = replace(specs[0], file_bytes=2048)
    unavailable = replace(small, cc="delay_based")
    output = tmp_path / "runs.csv"
    run_grid([small, unavailable], output, limit=1)
    run_grid([small, unavailable], output)
    before = output.read_bytes()
    run_grid([small, unavailable], output)
    assert output.read_bytes() == before
    with output.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert len(rows) == 2
    assert rows[0]["verified"] == "True"
    assert rows[1]["verified"] == "False" and rows[1]["error"]
    summarize(output, tmp_path / "plots", tmp_path / "summary.md")
    assert "Success" in (tmp_path / "summary.md").read_text(encoding="utf-8")
    assert (tmp_path / "plots" / "goodput_loss.png").exists()


def test_unavailable_configuration_is_not_mislabeled() -> None:
    spec = load_specs(Path("experiments/scenarios.yaml"))[0]
    row = run_one(replace(spec, cc="delay_based"), "test")
    assert row["completed"] is False
    assert row["verified"] is False
    assert row["error"]

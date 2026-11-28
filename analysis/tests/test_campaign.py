from collections import Counter
import csv
import json

import pytest

from analysis.campaign import FIELDS, admitted_scenarios, main, plan, render


def test_final_order_has_six_methods_and_five_paired_seeds_per_scenario():
    rows = plan("final")
    assert len(rows) == 180
    assert rows == plan("final")
    assert [row["order"] for row in rows] == list(range(1, 181))
    combinations = Counter((row["scenario"], row["method"]) for row in rows)
    assert len(combinations) == 36
    assert set(combinations.values()) == {5}
    seeds = {row["seed"] for row in rows if row["scenario"] == "domain-positive"}
    assert len(seeds) == 5
    assert all(len({row["method"] for row in rows if row["scenario"] == "domain-positive"
                    and row["seed"] == seed}) == 6 for seed in seeds)


def test_variant_does_not_change_the_experimental_conditions():
    rows = [row for row in plan("final") if row["scenario"] == "domain-positive" and row["repetition"] == 1]
    rendered = {row["method"]: render(row) for row in rows}
    baseline = rendered["fixed-tuned"][0]
    for spec, metadata in rendered.values():
        assert {key: spec[key] for key in spec if key != "recovery"} == {
            key: baseline[key] for key in baseline if key != "recovery"}
        assert metadata["verified"] is False
        assert spec["recovery"]["execution"]["operation"] == "REBALANCE"
    assert rendered["full-method"][0]["recovery"]["adaptiveThrottleEnabled"]
    assert rendered["full-method"][0]["recovery"]["riskOrderingEnabled"]


def test_single_repetition_batches_cover_all_pairs_and_expand_without_changing_order(tmp_path, monkeypatch, capsys):
    rows = plan("final")
    order_path = tmp_path / "order.csv"
    with order_path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    selected = set()
    for repetition in range(1, 6):
        monkeypatch.setattr("sys.argv", ["campaign.py", "batch", str(order_path), "--repetition", str(repetition)])
        main()
        numbers = [int(line.split("\t")[0]) for line in capsys.readouterr().out.splitlines()]
        expected = [row for row in rows if row["repetition"] == repetition]
        assert numbers == [row["order"] for row in expected]
        assert len(numbers) == 36
        assert len({(row["scenario"], row["method"]) for row in expected}) == 36
        assert len({row["seed"] for row in expected}) == 1
        assert selected.isdisjoint(numbers)
        selected.update(numbers)
    assert selected == set(range(1, 181))


def test_repetition_filter_cannot_silently_reduce_pilot(tmp_path, monkeypatch):
    order_path = tmp_path / "pilot.csv"
    with order_path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, FIELDS)
        writer.writeheader()
        writer.writerows(plan("pilot"))
    monkeypatch.setattr("sys.argv", ["campaign.py", "batch", str(order_path), "--repetition", "1"])
    with pytest.raises(SystemExit) as error:
        main()
    assert error.value.code == 2


def test_partial_campaign_requires_verified_outcomes_for_all_six_pilots(tmp_path):
    rows = plan("pilot")
    with (tmp_path / "order.csv").open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    (tmp_path / "runtime").mkdir()
    (tmp_path / "runtime/remaining-docker-resources.txt").touch()
    rejected = next(row for row in rows if row["scenario"] == "broker-failure-burst")
    accepted = [row for row in rows if row != rejected]
    (tmp_path / "run-index.jsonl").write_text(
        "\n".join(json.dumps(dict(row, finalState="COMPLETED", verified=True)) for row in accepted),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Every pilot case"):
        admitted_scenarios(tmp_path)
    (tmp_path / "blocked.tsv").write_text(
        f'{rejected["order"]}\tbroker-failure-burst\tdisk-constrained\n', encoding="utf-8",
    )
    assert admitted_scenarios(tmp_path) == {row["scenario"] for row in accepted}

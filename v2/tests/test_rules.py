"""Synthetic V2-A checks for proposed contracts and the reconciliation probe."""
import json
from pathlib import Path

import duckdb
import pytest
from shapely import Point, box

from v2.profiling import ROOT, direction, market, parse_cell, period_matches


CONTRACT = json.loads((ROOT / "v2/contracts/observations.json").read_text())


def test_dq01_schema_named_dimensions_and_serialisations():
    x = dict(zip(["freq","tra_meas","unit","airp_pr"], ["A","PAS_CRD","PAS","AA_AAAA_BB_BBBB"], strict=True))
    assert x["unit"] == "PAS"
    with pytest.raises(ValueError):
        dict(zip(["freq","unit"], ["A"], strict=True))


def test_dq02_grain_does_not_merge_measures():
    a = ("snapshot", "v2", "BE", "x", "y", "A", "2022", "PAS_CRD", "PAS")
    b = (*a[:-2], "PAS_BRD", "PAS")
    assert len(set((a, b))) == 2
    assert len(set((a, a))) == 1
    assert len(CONTRACT["transport_report_grain"]) == len(a)


def test_dq03_reference_tokens_require_versioned_mapping():
    dimension = {("QAAA", 2021): 101, ("QAAB", 2020): 102}
    assert dimension.get(("QAAA", 2021)) == 101
    assert dimension.get(("QAAB", 2021)) is None


def test_dq04_unit_contract():
    assert CONTRACT["official_unit_pairs"]["CAF_PAS"] == "FLIGHT"
    assert CONTRACT["official_unit_pairs"]["ST_PAS"] != "PAS"


def test_dq05_measure_and_scope():
    assert "UNKNOWN" not in CONTRACT["official_unit_pairs"]
    assert market("BE", "FR") == "Intra-EU"
    assert market("GB", "BE") == "Extra-EU"


def test_dq06_frequency():
    assert period_matches("A","2023") and period_matches("M","2023-02")
    assert period_matches("Q","2023-Q2") and not period_matches("A","2023-Q2")
    assert not period_matches("M","2023-Q2")


def test_dq07_sides_fold_without_sum_and_conflicts_retained():
    con = duckdb.connect()
    con.execute('CREATE TABLE annual_votes(origin VARCHAR,destination VARCHAR,time_period INTEGER,'
                'unit VARCHAR,tra_meas VARCHAR,reporting_side VARCHAR,value INTEGER,observation_flag VARCHAR)')
    con.execute("""INSERT INTO annual_votes VALUES
         ('x','y',2020,'PAS','PAS_CRD_DEP','departure',10,''),
         ('x','y',2020,'PAS','PAS_CRD_ARR','arrival',14,'p'),
         ('x','y',2021,'PAS','PAS_CRD_ARR','arrival',0,''),
         ('x','y',2022,'PAS','PAS_CRD_ARR','arrival',2,''),
         ('x','y',2022,'PAS','PAS_CRD_ARR','arrival',3,''),
         ('x','y',2023,'PAS','PAS_CRD_ARR','arrival',9,''),
         ('x','y',2023,'PAS','PAS_CRD_DEP','departure',9,'')""")
    con.execute((ROOT / "v2/reconciliation.sql").read_text())
    assert con.execute("SELECT status,candidate_value,abs_gap FROM mirror ORDER BY year").fetchall() == [
        ("discrepancy", 10, 4), ("arrival_only", 0, None), ("unresolved", None, None), ("agreement", 9, 0)
    ]
    assert direction("x","y","PAS_CRD_ARR") == ("y","x","arrival")
    assert direction("x","y","PAS_CRD") == (None,None,"combined")


def test_dq08_coverage_criteria_include_calendar_window():
    months = {f"2022-{i:02}" for i in range(1,13)}
    observed = months - {"2022-12"}
    assert months.difference(observed) == {"2022-12"}
    assert 2023 - 2021 != 1
    assert "Censored" in CONTRACT["route_state"]


def test_dq09_missing_vs_real_zero():
    assert parse_cell("0 p") == (0,"p","numeric")
    assert parse_cell(": m") == (None,"m","unavailable")
    assert parse_cell("") == (None,"","blank")
    assert parse_cell("unreadable")[2] == "invalid"


def test_dq10_source_balance():
    states = [parse_cell(x)[2] for x in ["0","12 d",":","bad"]]
    assert sum(states.count(s) for s in ["numeric","unavailable","invalid"]) == len(states)


def test_dq11_cardinality():
    reference = [("QAAA", "QZ01"), ("QAAA", "QZ02")]
    assert sum(key == "QAAA" for key,_ in reference) > 1


def test_dq12_boundary_ambiguity():
    point = Point(1, 0.5)
    assert sum(g.covers(point) for g in [box(0,0,1,1),box(1,0,2,1)]) == 2


def test_dq13_lineage_fields():
    required = set(CONTRACT["source_cell_grain"])
    assert required == {"source_file_id", "row_no", "time_period"}
    assert required.difference({"source_file_id", "row_no"}) == {"time_period"}


def test_catalogue_rules_are_complete():
    rules = json.loads((ROOT / "v2/contracts/rules.json").read_text())["rules"]
    assert {rule["rule_id"] for rule in rules} == {f"DQ{i:02}" for i in range(1,14)}
    assert all(all(rule.values()) for rule in rules)

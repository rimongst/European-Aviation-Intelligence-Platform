"""Private analytical Gold integration tests using invented Silver inputs."""
import importlib
import json
from types import SimpleNamespace

import duckdb
import pytest

from test_silver import fixture
from v2.silver.registry import build as silver_build, sha

gold = importlib.import_module("v2.gold.build")


@pytest.fixture(scope="module")
def published(tmp_path_factory):
    root = tmp_path_factory.mktemp("gold")
    args, inputs = fixture(root)
    for country in ("be", "fr"):
        p = args.source / f"estat_avia_par_{country}.tsv"
        lines = p.read_text().splitlines()
        records = [lines[0] + "\t2025\t2026\t2027"]
        for line in lines[1:]:
            if line.startswith("A,") and "PAS_CRD_DEP,PAS,BE_QAAA_FR_QAAB" in line:
                line += "\t100\t120\t130"
            elif line.startswith("A,") and "PAS_CRD_ARR" in line:
                line += "\t99\t120\t: "
            else:
                line += "\t: \t: \t: "
            records.append(line)
        if country == "be":
            records.append("A,ST_PAS_DEP,SEAT,BE_QAAA_FR_QAAB\t: \t: \t2\t: \t: \t: \t: \t: ")
        p.write_text("\n".join(records) + "\n")
        inputs[p.name].update(bytes=p.stat().st_size, sha256=sha(p))
    extra = {
        "estat_avia_pana.tsv": (
            "freq,unit,tra_meas,rep_airp\\TIME_PERIOD\t2024\t2025\t2026\n"
            "A,PAS,PAS_CRD,BE_QAAA\t0\t400\t600\n"
        ),
        "estat_nama_10r_3gdp.tsv": (
            "freq,unit,geo\\TIME_PERIOD\t2025\t2026\n"
            "A,EUR_HAB,BE00\t10\t11\n"
            "A,PPS_EU27_2020_HAB,BE00\t15\t16\n"
        ),
    }
    for name, content in extra.items():
        p = args.source / name
        p.write_text(content)
        inputs[name] = {"bytes":p.stat().st_size,"sha256":sha(p),"source":"synthetic"}
    args.manifest.write_text(json.dumps({"files": inputs}))
    silver = silver_build(args)
    config = SimpleNamespace(silver=silver, output=root/"warehouse", reference=None,
                             threads=1, memory="256MB", spill_gib=1, min_free_gib=0)
    release = gold.build(config)
    return config, release, args.source, inputs


def test_canonical_annual_selection_and_confidentiality(published):
    config, release, source, inputs = published
    with duckdb.connect(str(release/"gold.duckdb"), read_only=True) as con:
        assert con.execute("""SELECT year,value,decision,market FROM fact_route_measure_year
              WHERE measure_family='PAS_CRD' ORDER BY year""").fetchall() == [
                  (2022,0,"dual_agreement_departure","Intra-EU"),
                  (2025,100,"dual_within_threshold_departure","Intra-EU"),
                  (2026,120,"dual_agreement_departure","Intra-EU"),
                  (2027,130,"single_departure","Intra-EU")]
        assert con.execute("""SELECT count(*) FROM annual_candidate WHERE year=2023
                         AND route_year_block>0 AND departure_value IS NULL AND arrival_value IS NULL""").fetchone()[0] == 2
        assert con.execute("SELECT count(*) FROM fact_route_measure_year WHERE year=2023").fetchone()[0] == 0
        assert con.execute("SELECT count(*) FROM vw_route_airport_contribution WHERE year=2023").fetchone()[0] == 0
        assert con.execute("SELECT count(*) FROM fact_route_measure_year WHERE silver_observation_id IS NULL").fetchone()[0] == 0
        assert con.execute("""SELECT value FROM fact_route_measure_year
                     WHERE measure_family='PAS_BRD' AND year=2024""").fetchone() == (5,)
        assert con.execute("SELECT count(load_factor) FROM vw_route_load_factor").fetchone()[0] == 0
        assert con.execute("SELECT load_factor_status FROM vw_route_load_factor WHERE year=2024").fetchone() == ("coverage_unverified",)
        assert con.execute("""SELECT included FROM reconciliation_sensitivity WHERE year=2025
                         AND measure_family='PAS_CRD' AND policy_id='relative-0.5pct'""").fetchone() == (0,)
    assert all(sha(source/name)==item["sha256"] for name,item in inputs.items())
    original = (release/"run.json").read_bytes()
    assert gold.build(config) == release
    assert (release/"run.json").read_bytes() == original


def test_adjacent_growth_and_observation_status(published):
    _, release, _, _ = published
    with duckdb.connect(str(release/"gold.duckdb"), read_only=True) as con:
        assert con.execute("""SELECT year,observation_status,transition_status FROM fact_route_status_year
                          WHERE observation_status<>'Unknown' ORDER BY year""").fetchall() == [
            (2022,"Observed Zero Passengers","Unknown"),(2023,"Suppressed","Unknown"),
            (2025,"Observed Active","First Observed"),(2026,"Observed Active","Observed Retained"),
            (2027,"Observed Active","Observed Retained"),(2028,"Censored","Censored")]
        rows = con.execute("""SELECT year,growth_rate FROM vw_route_growth
                         WHERE measure_family='PAS_CRD' ORDER BY year""").fetchall()
        assert rows[:2] == [(2022,None),(2025,None)]
        assert rows[2][1] == pytest.approx(.2)
        assert con.execute("SELECT count(*) FROM fact_region_year WHERE region_vintage <> 'Unknown' AND year <> 2021").fetchone() == (0,)


def test_atomic_failure_and_recovery(published, tmp_path, monkeypatch):
    config, _, _, _ = published
    options = SimpleNamespace(**vars(config))
    options.output = tmp_path/"retry"
    def fail(_con):
        raise RuntimeError("artificial validation failure")
    with monkeypatch.context() as patch:
        patch.setattr(gold,"verify_gold",fail)
        with pytest.raises(RuntimeError, match="artificial"):
            gold.build(options)
    assert not list(options.output.glob("[!.]*"))
    failures = list(options.output.glob(".*.*/run.json"))
    assert len(failures)==1 and json.loads(failures[0].read_text())["status"]=="failed"
    assert gold.build(options).is_dir()


def test_reference_does_not_backfill_or_guess():
    from v2.gold.reference import category
    assert "Required" in str(category("2"))
    assert "Unknown" in str(category("inactive or ambiguous note"))


def test_official_airport_and_regional_units(published):
    _, release, _, _ = published
    with duckdb.connect(str(release/"gold.duckdb"), read_only=True) as con:
        assert con.execute("""SELECT provenance,value FROM fact_airport_year WHERE year=2025
             AND (metric_id='PAS_CRD_departure' OR provenance='official_airport_observation')
             ORDER BY provenance""").fetchall() == [
                 ("official_airport_observation",400),("route_observed_partial",100)]
        assert con.execute("""SELECT comparability,growth_rate FROM vw_airport_growth
                             WHERE year=2025""").fetchone() == ("zero_denominator",None)
        assert con.execute("""SELECT unit,value,pps_per_inhabitant_candidate FROM vw_region_economic
                 WHERE year=2025 ORDER BY unit""").fetchall() == [
                     ("EUR_HAB",10,False),("PPS_EU27_2020_HAB",15,True)]
        assert con.execute("""SELECT distinct comparability,growth_rate FROM vw_region_growth WHERE year=2026""").fetchall() == [
            ("geography_vintage_unresolved",None)]


def test_gold_query_is_single_select_without_external_access(published, capsys, monkeypatch):
    from v2.gold.cli import main
    _, release, _, _ = published
    for sql, status in (
        ("SELECT count(*) FROM vw_route_year",0),
        ("SELECT 1; SELECT 2",1),
        ("SELECT * FROM read_text('/etc/hosts')",1),
        ("SET enable_external_access=true",1),
        ("COPY (SELECT 1) TO '/tmp/should-not-be-created'",1),
    ):
        monkeypatch.setattr("sys.argv",["gold","query",str(release),sql])
        assert main()==status
    assert "columns" in capsys.readouterr().out

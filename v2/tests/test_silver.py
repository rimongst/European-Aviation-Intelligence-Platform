"""Silver ETL tests on an invented, source-key-oriented snapshot."""
import csv
import json
from types import SimpleNamespace

import duckdb
import pytest

from v2.silver.parsing import header
from v2.silver.registry import build, sha
from v2.silver.warehouse import period_record


def fixture(tmp_path):
    root = tmp_path / "source"
    root.mkdir()
    with (root / "airports.dat").open("w", newline="") as stream:
        writer = csv.writer(stream)
        for i, code in enumerate(("QAAA","QAAB"), 1):
            writer.writerow([i, code, "Test", "Synthetic", f"AA{chr(64+i)}", code,
                             49, 3, 0, 0, "U", "UTC", "airport", "fixture"])
    (root / "estat_avia_par_be.tsv").write_text(
        "freq,tra_meas,unit,airp_pr\\TIME_PERIOD\t2022\t2023\t2024\t2024-01\t2024-Q1\n"
        "A,PAS_CRD_DEP,PAS,BE_QAAA_FR_QAAB\t0\t: c\t100\t: \t: \n"
        "M,PAS_CRD_DEP,PAS,BE_QAAA_FR_QAAB\t: \t: \t: \t21 e\t: \n"
        "Q,PAS_CRD_DEP,PAS,BE_QAAA_FR_QAAB\t: \t: \t: \t: \t: @C\n"
        "A,PAS_BRD_DEP,PAS,BE_QAAA_FR_QAAB\t0n\t2\t5\t: \t: \n"
        "A,PAS_CRD_DEP,PAS,BE_QAAA_FR_QA99\t22\t: \t: \t: \t: \n"
        "A,PAS_CRD_DEP,PAS,BE_QAAA_FR_QAAC\t10\t: \t: \t: \t: \n"
    )
    (root / "estat_avia_par_fr.tsv").write_text(
        "freq,unit,tra_meas,airp_pr\\TIME_PERIOD\t2022\t2023\t2024\t2024-01\t2024-Q1\n"
        "A,PAS,PAS_CRD_ARR,FR_QAAB_BE_QAAA\t0\t90\t110\t: \t: \n"
        "M,PAS,PAS_CRD_ARR,FR_QAAB_BE_QAAA\t: \t: \t: \t21\t: \n"
        "Q,PAS,PAS_CRD_ARR,FR_QAAB_BE_QAAA\t: \t: \t: \t: \t22\n"
    )
    (root / "nuts2_boundaries.geojson").write_text(json.dumps({
        "name":"NUTS_RG_01M_2021_4326_LEVL_2.geojson",
        "features":[{"properties":{"NUTS_ID":"BE00","LEVL_CODE":2},
                     "geometry":{"type":"Polygon","coordinates":[[[2,48],[4,48],[4,50],[2,50],[2,48]]]}}]
    }))
    (root / "airport_to_nuts2_mapping.csv").write_text("airport_code,nuts2_region\nQAAA,BE00\n")
    manifest = tmp_path / "manifest.json"
    files = {path.name: {"bytes": path.stat().st_size,"sha256": sha(path),"source":"synthetic"}
             for path in root.iterdir()}
    manifest.write_text(json.dumps({"files":files}))
    return SimpleNamespace(source=root,output=tmp_path/"runs",manifest=manifest,only=[],threads=1,
                           memory="256MB",spill_dir=None,spill_gib=1,min_free_gib=0,batch_size=15,
                           precedence="departure",no_arrival_fallback=False), files


def test_headers_and_periods():
    assert header("freq,tra_meas,unit,airp_pr\\TIME_PERIOD\t2024 ")[0][1] == "tra_meas"
    assert period_record("file",0,"2024-02")["period_end"].isoformat()=="2024-02-29"
    assert period_record("file",0,"2024-Q4")["period_start"].isoformat()=="2024-10-01"
    with pytest.raises(ValueError):
        header("freq,unit\\TIME_PERIOD\t2024\t2024 ")


def test_logical_reconstruction_and_mirrors(tmp_path):
    args, inputs = fixture(tmp_path)
    release = build(args)
    with duckdb.connect(str(release / "silver.duckdb"), read_only=True) as con:
        assert con.execute("SELECT count(*) FROM bronze_cell").fetchone()[0] == 45
        assert con.execute("SELECT count(*) FROM bronze_cell WHERE implicit_colon AND raw_value=': '").fetchone()[0] == 30
        assert con.execute("SELECT count(*) FROM silver_route_observation").fetchone()[0] == 15
        assert con.execute("""SELECT period,reconciliation_status,candidate_selected_value
           FROM reporting_reconciliation WHERE measure_family='PAS_CRD' AND frequency='A'
             AND destination_token='FR_QAAB' ORDER BY period""").fetchall() == [
             ("2022","Exact Match",0),("2023","Confidentiality blocked",None),("2024","Material Difference",None)]
        assert con.execute("""SELECT reconciliation_status,candidate_selected_value FROM reporting_reconciliation
           WHERE frequency='Q'""").fetchone() == ("Confidentiality blocked",None)
        assert con.execute("""SELECT candidate_selected_value,quality_comparison FROM reporting_reconciliation
           WHERE frequency='M'""").fetchone() == (None,"flagged / unflagged")
        assert con.execute("SELECT count(*) FROM silver_route_observation WHERE parse_status='rounded_below_half' AND numeric_value IS NULL").fetchone()[0] == 1
        assert con.execute("""SELECT origin_token,destination_token FROM silver_route_observation
           WHERE reporting_side='arrival' AND frequency='A' LIMIT 1""").fetchone()==("BE_QAAA","FR_QAAB")
        assert con.execute("""SELECT reconciliation_status,candidate_selected_value FROM reporting_reconciliation
           WHERE measure_family='PAS_BRD' AND period='2024'""").fetchone()==("Departure only",5)
        assert con.execute("""SELECT count(*) FROM silver_route_observation
           WHERE raw_airport_pair LIKE '%QAAC' AND destination_airport_id IS NULL""").fetchone()[0]==1
        assert con.execute("SELECT endpoint_status FROM silver_route_observation WHERE raw_airport_pair LIKE '%QA99'").fetchone()[0] == 'airport_set_or_numeric'
        assert con.execute("SELECT status FROM dim_airport_region_mapping").fetchone()[0] == "Exact Match"
        assert con.execute("SELECT count(*) FROM reporting_coverage WHERE period_complete IS NOT NULL").fetchone()[0] == 0
    run = json.loads((release/"run.json").read_text())
    assert build(args) == release
    assert json.loads((release/"run.json").read_text())["run_id"] == run["run_id"]
    assert all(sha(args.source / name)==info["sha256"] for name, info in inputs.items())


def test_failed_attempt_resumes_from_eligible_checkpoints(tmp_path, monkeypatch):
    from v2.silver import warehouse
    args,_ = fixture(tmp_path)
    original = warehouse.create_warehouse
    def stop_after_projection(*_args):
        raise RuntimeError("interrupted check")
    monkeypatch.setattr(warehouse,"create_warehouse",stop_after_projection)
    with pytest.raises(RuntimeError, match="interrupted"):
        build(args)
    assert not any(p.is_symlink() for p in args.output.iterdir())
    checkpoints = {p:p.stat().st_mtime_ns for p in args.output.rglob("asset.json")}
    assert len(checkpoints)==2
    monkeypatch.setattr(warehouse,"create_warehouse",original)
    release=build(args)
    assert all(p.stat().st_mtime_ns==stamp for p,stamp in checkpoints.items())
    statuses = {json.loads(p.read_text())["status"] for p in (release/"attempts").glob("*.json")}
    assert statuses=={"failed","success"}


def test_paths_and_hashes_protect_input(tmp_path):
    args,_=fixture(tmp_path)
    original=args.output
    args.output=args.source/"should-not-exist"
    with pytest.raises(ValueError,match="isolated"):
        build(args)
    assert not args.output.exists()
    args.output=original
    p=args.source/"estat_avia_par_be.tsv"
    p.write_text(p.read_text()+"different\n")
    with pytest.raises(ValueError,match="Archive mismatch"):
        build(args)


def test_relative_threshold_boundaries_and_same_side_duplicates(tmp_path):
    from v2.silver.warehouse import MIRROR, quote
    con = duckdb.connect()
    con.execute("""CREATE TABLE votes AS
        SELECT concat(side, i) AS observation_id, 'snap' AS source_snapshot_id, 'BE_QAAA' AS origin_token,
        'FR_QAAB' AS destination_token, 'A' AS frequency, (2020+i)::VARCHAR AS period, 2020+i AS year,
        'PAS_CRD' AS measure_family, 'B1' AS measurement_basis, 'PAS' AS unit, 'Intra-EU' AS market,
        side AS reporting_side, if(side='departure',100,[100,99,95,90,89][i+1])::DECIMAL(28,8) AS numeric_value,
        'unflagged' AS quality_status, 'None' AS confidentiality_status, 'a' AS origin_airport_id,
        'b' AS destination_airport_id FROM range(5) t(i) CROSS JOIN (VALUES ('departure'),('arrival')) s(side)""")
    con.execute("INSERT INTO votes SELECT * REPLACE('duplicate' AS observation_id) FROM votes WHERE year=2024 AND reporting_side='departure'")
    votes = tmp_path / "votes.parquet"
    con.sql("SELECT * FROM votes").write_parquet(str(votes))
    sql = MIRROR.replace("$votes", quote(votes)).replace("$arrival_fallback","true")         .replace("$prefer_arrival","false").replace("$policy_version",quote("test"))
    assert con.execute(f"SELECT reconciliation_status FROM ({sql}) ORDER BY year").fetchall() == [
        ("Exact Match",),("Minor Difference",),("Moderate Difference",),("Material Difference",),
        ("Unresolved duplicate",)]


def test_existing_release_rejects_changed_artifact(tmp_path):
    args,_ = fixture(tmp_path)
    release = build(args)
    with (release/"silver.duckdb").open("ab") as stream:
        stream.write(b"changed")
    with pytest.raises(ValueError,match="failed verification"):
        build(args)

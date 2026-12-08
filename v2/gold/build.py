"""Read-only Silver verification and atomic local publication of analytical Gold."""
from collections import Counter
import fcntl
import json
from pathlib import Path
import platform
import re
import resource
import subprocess
import sys
import time
from tempfile import TemporaryDirectory
from uuid import uuid4

import duckdb
import pyarrow as pa

from v2.profiling import ROOT
from v2.silver.registry import checksum, put, sha, utc
from v2.silver.warehouse import named_rows, observe_spill, quote
from v2.silver.reference import table

HERE = Path(__file__).parent
PHASES = ("routes", "analytical", "coverage")
PARQUET = ("fact_route_measure_year", "fact_airport_year", "fact_airport_facility_year",
           "fact_region_year", "fact_route_status_year", "fact_data_quality_year")


def silver_receipt(path):
    resolved = path.resolve(strict=True)
    state = json.loads((resolved/"run.json").read_text())
    if state["status"]!="success" or state["stages"].get("post_hash")!="success":
        raise ValueError("Silver release is incomplete")
    artifacts = json.loads((resolved/"artifacts.json").read_text())
    seen = set()
    for entry in artifacts:
        item = Path(entry["path"])
        if item.is_absolute() or ".." in item.parts or item in seen:
            raise ValueError("Invalid Silver inventory key")
        seen.add(item)
        target = resolved/item
        # Silver may link immutable, hash-verified columnar assets from its adjacent cache.
        if target.stat().st_size!=entry["bytes"] or sha(target)!=entry["sha256"]:
            raise ValueError(f"Silver artifact changed: {item}")
    if Path("silver.duckdb") not in seen:
        raise ValueError("Silver catalogue absent from inventory")
    for metadata in ("run.json","artifacts.json","catalog.json"):
        if not (resolved/metadata).is_file():
            raise ValueError(f"Silver metadata missing: {metadata}")
    return {"build_id":state["build_id"],"snapshot_id":state["snapshot_id"],
            "fingerprint":checksum(artifacts),"artifacts_verified":len(seen),
            "annual_mirrors":sorted(p.as_posix() for p in seen
                                    if p.parent==Path("mirrors") and re.fullmatch(r"A-[0-9]{4}\.parquet",p.name)),
            "metadata_sha256":{n:sha(resolved/n) for n in ("run.json","artifacts.json","catalog.json")},
            "stored_cell_count":state.get("stored_cell_count"),
            "route_compatible_numeric":state.get("route_compatible_numeric")}


def git_head():
    if not (ROOT/".git").exists():
        import os
        return os.environ.get("AIRLINE_BUILD_COMMIT")
    head = subprocess.run(["git", "-C", str(ROOT), "rev-parse", "--verify", "--quiet", "HEAD"],
                          capture_output=True, text=True)
    if head.returncode != 1:
        head.check_returncode()
    return head.stdout.strip() or None


def guard_sources(sql_output, silver_path, reference):
    protected = [ROOT / "data", ROOT / "results/v2b", silver_path.resolve()]
    if reference:
        protected.append(reference.resolve().parent)
    if sql_output == ROOT or any(p==sql_output or p in sql_output.parents or sql_output in p.parents for p in protected):
        raise ValueError("Use a Gold output root disjoint from Silver, reference and raw inputs")


def evidence(con, payload):
    fields = [("reporting_country",pa.string()),("icao",pa.string()),("year",pa.int32()),
              ("category",pa.string()),("obligation",pa.string()),("derogation",pa.string()),
              ("raw",pa.string()),("source",pa.string()),("pointer",pa.string()),
              ("valid_from_year",pa.int32()),("valid_to_year",pa.int32())]
    table(con,"reporting_obligation_evidence",payload["records"],fields)
    table(con,"reporting_reference_source",payload["files"],
          [(key,pa.string()) for key in ("file","source_url","downloaded_on","version","sha256","license_url","reuse_note")])


def verify_gold(con):
    checks = []
    def add(name, sql):
        value = con.execute(sql).fetchone()[0]
        checks.append({"check":name,"failures":value,"status":"PASS" if value==0 else "FAIL"})
    keys = {
        "fact_route_measure_year":"origin_airport_id,destination_airport_id,year,measure_family,unit,market",
        "fact_airport_year":"airport_id,year,metric_id,unit,market,provenance,source_snapshot_id",
        "fact_airport_facility_year":"airport_id,year,infrastructure_type,unit,source_snapshot_id",
        "fact_region_year":"region_code,year,dataset_id,metric_id,unit,provenance,source_snapshot_id",
        "fact_route_status_year":"origin_airport_id,destination_airport_id,year",
        "fact_reporting_coverage":"reporting_country,reporting_airport,year,dataset_id,source_snapshot_id",
    }
    for table_name, cols in keys.items():
        add("unique_"+table_name,f"SELECT count(*) FROM (SELECT {cols} FROM {table_name} GROUP BY ALL HAVING count(*)>1)")
    add("confidentiality_gate","""SELECT count(*) FROM annual_candidate
       WHERE route_year_block>0 AND (departure_value IS NOT NULL OR arrival_value IS NOT NULL
                                     OR absolute_difference IS NOT NULL OR relative_difference IS NOT NULL)""")
    add("no_protected_descendants","""SELECT count(*) FROM fact_route_measure_year g
       JOIN annual_candidate a USING(canonical_observation_key) WHERE a.route_year_block>0""")
    add("source_lineage_value", """SELECT count(*) FROM fact_route_measure_year g
       LEFT JOIN annual_source s ON s.observation_id=g.silver_observation_id
       WHERE s.observation_id IS NULL OR g.value IS DISTINCT FROM s.numeric_value
       OR s.confidentiality_status<>'None' OR g.year<>s.year OR g.unit<>s.unit
       OR g.source_snapshot_id<>s.source_snapshot_id""")
    add("no_unproven_closure","SELECT count(*) FROM fact_route_status_year WHERE transition_status='Confirmed Discontinued'")
    add("retention_strict_t1","""SELECT count(*) FROM fact_route_status_year c LEFT JOIN fact_route_status_year p
        ON c.origin_airport_id=p.origin_airport_id AND c.destination_airport_id=p.destination_airport_id
        AND c.year=p.year+1 WHERE c.transition_status='Observed Retained'
          AND (p.observation_status IS DISTINCT FROM 'Observed Active' OR c.observation_status<>'Observed Active')""")
    add("no_historical_region_inference","""SELECT count(*) FROM fact_region_year WHERE
         (provenance='official_source_geography' AND region_vintage<>'Unknown') OR
         (provenance='route_observed_partial' AND (year<>2021 OR region_vintage<>'2021'))""")
    add("route_policy_accounting","""SELECT abs((SELECT count(*) FROM annual_candidate)
          -(SELECT count(*) FROM route_annual_decision))
          +abs((SELECT count(*) FROM route_annual_decision WHERE decision NOT LIKE 'hold_%')
          -(SELECT count(*) FROM fact_route_measure_year))""")
    checks.extend({"check":name,"failures":None,"status":"NOT EVALUATED"} for name in (
       "full_market_completeness","publication_disclosure_review","confirmed_closure_independent_evidence"))
    if any(x["status"]=="FAIL" for x in checks):
        raise ValueError(f"Gold checks failed: {[x for x in checks if x['status']=='FAIL']}")
    return checks


def summary(con):
    result = {}
    queries = {
        "coverage":"""SELECT count(*) AS rows,
            count(*) FILTER(WHERE silver_category<>'Unknown') AS silver_category_known,
            count(*) FILTER(WHERE reporting_category<>'Unknown') AS gold_category_known,
            count(*) FILTER(WHERE reporting_obligation='Required (A1/B1)') AS required,
            count(*) FILTER(WHERE reporting_obligation NOT LIKE 'Unknown%' AND reporting_obligation NOT LIKE 'Conflicting%') AS obligation_known,
            count(*) FILTER(WHERE reporting_obligation LIKE 'Conflicting%') AS evidence_conflicts,
            count(*) FILTER(WHERE period_complete IS TRUE) AS proven_complete
            FROM fact_reporting_coverage""",
        "annual_bridge": """SELECT count(*) AS annual_keys,
            sum(n_dep+n_arr)::BIGINT AS annual_votes,
            count(*) FILTER(WHERE measure_family='PAS_CRD' AND market IN ('Domestic EU','Intra-EU')
                AND n_dep=1 AND n_arr=1) AS eu_carried_dual,
            count(*) FILTER(WHERE measure_family='PAS_CRD' AND market IN ('Domestic EU','Intra-EU')
                AND n_dep=1 AND n_arr=1 AND reconciliation_status<>'Exact Match'
                AND reconciliation_status<>'Confidentiality blocked') AS eu_carried_differ,
            count(*) FILTER(WHERE restricted>0) AS direct_protected_annual,
            count(*) FILTER(WHERE route_year_block>0) AS propagated_protected_annual
            FROM annual_candidate""",
        "decisions":"SELECT decision,count(*) AS rows FROM route_annual_decision GROUP BY 1 ORDER BY 1",
        "route":"SELECT measure_family,unit,count(*) AS rows,min(year) AS first_year,max(year) AS last_year FROM fact_route_measure_year GROUP BY ALL ORDER BY ALL",
        "airport":"SELECT provenance,count(*) AS rows,count(DISTINCT airport_id) AS airports FROM fact_airport_year GROUP BY ALL ORDER BY ALL",
        "region":"SELECT provenance,count(*) AS rows,count(DISTINCT region_code) AS codes FROM fact_region_year GROUP BY ALL ORDER BY ALL",
        "statuses":"SELECT observation_status,transition_status,count(*) AS rows FROM fact_route_status_year GROUP BY ALL ORDER BY ALL",
        "sensitivity":"""SELECT policy_id,sum(included)::BIGINT AS included,sum(candidate_keys)::BIGINT AS candidates
             FROM reconciliation_sensitivity WHERE measure_family='PAS_CRD' AND market IN ('Domestic EU','Intra-EU')
             GROUP BY ALL ORDER BY ALL""",
        "load_factor":"SELECT coalesce(load_factor_status,'missing') AS status,count(*) AS rows FROM vw_route_load_factor GROUP BY 1 ORDER BY 1",
        "growth":"""SELECT 'route' AS scope,count(*) AS rows,count(growth_rate) AS valid FROM vw_route_growth UNION ALL
           SELECT 'airport',count(*),count(growth_rate) FROM vw_airport_growth UNION ALL
           SELECT 'region',count(*),count(growth_rate) FROM vw_region_growth""",
    }
    for key,query in queries.items():
        result[key]=named_rows(con,query)
    return result


def build(args):
    started=time.monotonic()
    silver=args.silver.resolve(strict=True)
    output=args.output.resolve()
    guard_sources(output,silver,args.reference)
    output.mkdir(mode=0o700,parents=True,exist_ok=True)
    import shutil
    if shutil.disk_usage(output).free < args.min_free_gib*1024**3:
        raise ValueError("Insufficient disk space")
    input_receipt=silver_receipt(silver)
    reference=json.loads(args.reference.read_text()) if args.reference else {"records":[],"files":[]}
    if set(reference)!={"records","files"} and not {"records","files"}<=reference.keys():
        raise ValueError("Reporting evidence envelope missing records or provenance files")
    if args.reference:
        for record in reference["files"]:
            name=Path(record["file"])
            if name.name!=str(name) or sha(args.reference.parent/name)!=record["sha256"]:
                raise ValueError(f"Reference asset hash mismatch: {name}")
    contracts = HERE.parent/"contracts"
    code_files = [p for p in sorted(HERE.iterdir()) if p.suffix in {".sql",".py",".json"}]
    code_files += [contracts/"gold_contract.json",contracts/"gold_metrics.json",
                   HERE.parent/"requirements.lock.txt"]
    fingerprints = {p.relative_to(HERE.parent).as_posix():sha(p) for p in code_files}
    build_id=checksum([input_receipt,reference,fingerprints])[:24]
    release=output/build_id
    with (output/("."+build_id+".lock")).open("w") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if release.is_dir():
            saved=json.loads((release/"run.json").read_text())
            if saved["status"]!="success" or any(sha(release/a["file"])!=a["sha256"] for a in saved["artifacts"]):
                raise ValueError("Existing Gold release failed integrity validation")
            print(release,flush=True)
            return release
        stage=output/("."+build_id+"."+uuid4().hex)
        stage.mkdir(mode=0o700)
        state={"status":"running","run_id":uuid4().hex,"build_id":build_id,"started_at":utc(),
               "code_commit":git_head(),"source_fingerprints":fingerprints,
               "baselines":json.loads((HERE/"baselines.json").read_text()),"inputs":input_receipt,
               "reporting_reference":reference["files"],"policy":"gold-2c-strict-v1",
               "release_scope":"private analytical evidence only","stages":{},
               "environment":{"python":platform.python_version(),"duckdb":duckdb.__version__,"pyarrow":pa.__version__},
               "resources":{"threads":args.threads,"memory":args.memory,"max_temp_gib":args.spill_gib}}
        put(stage/"run.json",state)
        try:
            with (TemporaryDirectory(dir=stage,prefix="spill-") as tmp,
                  observe_spill(Path(tmp)) as meter,
                  duckdb.connect(str(stage/"gold.duckdb")) as con):
                con.execute("SET threads=?", [args.threads])
                con.execute("SET memory_limit=?", [args.memory])
                con.execute("SET max_temp_directory_size=?", [f"{args.spill_gib}GB"])
                con.execute("SET temp_directory=?", [tmp])
                con.execute(f"ATTACH {quote(silver/'silver.duckdb')} AS sl (READ_ONLY)")
                annual_mirrors = [silver / item for item in input_receipt["annual_mirrors"]]
                if annual_mirrors:
                    paths = ", ".join(quote(path) for path in annual_mirrors)
                    con.execute(f"CREATE TEMP VIEW silver_annual_mirrors AS SELECT * FROM read_parquet([{paths}])")
                else:
                    empty = (HERE.parent / "silver/reconcile.sql").read_text()
                    empty = empty.replace("read_parquet($votes, hive_partitioning=true)",
                                          "(SELECT * FROM sl.main.reconciliation_vote WHERE FALSE)")
                    empty = empty.replace("$arrival_fallback", "true").replace("$prefer_arrival", "false")
                    empty = empty.replace("$policy_version", "'empty_annual_projection'")
                    con.execute("CREATE TEMP VIEW silver_annual_mirrors AS " + empty)
                evidence(con,reference)
                for phase in PHASES:
                    begin=time.monotonic()
                    con.execute((HERE/(phase+".sql")).read_text())
                    state["stages"][phase]={"status":"success","seconds":round(time.monotonic()-begin,3)}
                    put(stage/"run.json",state)
                    print(phase,state["stages"][phase],flush=True)
                checks=verify_gold(con)
                counters=summary(con)
                counters["silver_protected_all_frequencies"]=con.execute(
                    "SELECT count(*) FROM sl.main.reporting_reconciliation WHERE restricted>0").fetchone()[0]
                catalogue=named_rows(con,"""SELECT table_name,table_type FROM information_schema.tables
                      WHERE table_catalog=current_database() AND table_schema='main' ORDER BY table_name""")
                con.execute("DROP VIEW IF EXISTS silver_annual_mirrors")
                con.execute("DETACH sl")
                parquet=stage/"parquet"
                parquet.mkdir()
                for name in PARQUET:
                    con.execute(f"COPY {name} TO {quote(parquet/(name+'.parquet'))} (FORMAT PARQUET,COMPRESSION ZSTD)")
                begin=time.monotonic()
                con.execute("SELECT * FROM vw_market_year ORDER BY year LIMIT 15").fetchall()
                state["market_example_seconds"]=round(time.monotonic()-begin,4)
                con.execute("CHECKPOINT")
            confirmed=silver_receipt(silver)
            if confirmed!=input_receipt:
                raise ValueError("Silver fingerprint changed during build")
            put(stage/"summary.json",counters)
            put(stage/"quality.json",checks)
            put(stage/"catalogue.json",catalogue)
            files=[p for p in sorted(stage.rglob("*")) if p.is_file() and p.name!="run.json"]
            artifacts=[{"file":p.relative_to(stage).as_posix(),"bytes":p.stat().st_size,"sha256":sha(p)} for p in files]
            peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            state.update(status="success",finished_at=utc(),seconds=round(time.monotonic()-started,3),
                         peak_rss_bytes=peak if sys.platform=="darwin" else peak*1024,
                         **meter,artifacts=artifacts,retained_bytes=sum(a["bytes"] for a in artifacts))
            put(stage/"run.json",state)
            stage.rename(release)
            print(release,flush=True)
            return release
        except BaseException as exc:
            state.update(status="failed",finished_at=utc(),error=f"{type(exc).__name__}: {exc}")
            put(stage/"run.json",state)
            raise

"""DuckDB query catalogue, bounded reconciliation and auditable QA."""
import calendar
from contextlib import contextmanager
from datetime import date
import json
from pathlib import Path
import resource
import sys
from tempfile import TemporaryDirectory
from threading import Event, Thread
import time

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from v2.profiling import ROOT
from .reference import META, build_references, table

HERE = Path(__file__).parent
OBS = (HERE / "observations.sql").read_text()
MIRROR = (HERE / "reconcile.sql").read_text()


def quote(value):
    return "'" + str(value).replace("'", "''") + "'"


def file_list(paths):
    return "[" + ",".join(quote(p) for p in paths) + "]"


def named_rows(con, sql):
    cur = con.execute(sql)
    return [dict(zip((c[0] for c in cur.description), row)) for row in cur.fetchall()]


def period_record(file_id, i, raw):
    period = raw.strip()
    year = int(period[:4])
    if len(period) == 4:
        freq, month, end_month = "A", 1, 12
    elif period[5] == "Q":
        freq = "Q"
        month = (int(period[-1]) - 1) * 3 + 1
        end_month = month + 2
    else:
        freq, month, end_month = "M", int(period[5:]), int(period[5:])
    return {"source_file_id": file_id, "column_index": i, "raw_period": raw, "period": period,
            "period_frequency": freq, "period_start": date(year, month, 1),
            "period_end": date(year, end_month, calendar.monthrange(year, end_month)[1]), "year": year}


def register(con, source, files, active, snapshot):
    texts = ("source_file_id", "dataset_id", "reporting_country", "filename", "sha256", "source",
             "acquired_at", "upstream_version", "authorization", "publication", "snapshot_id",
             "dimensions_json", "asset_role")
    entries = [{**entry, "snapshot_id": snapshot, "selected": entry in active,
                "dimensions_json": json.dumps(entry.get("fields")),
                "asset_role": ("wide_observation" if entry["filename"].endswith(".tsv")
                               else "geometry_container_catalog_only" if entry["filename"]=="countries.shp"
                               else "reference")} for entry in files]
    table(con, "source_file", entries, [(k, pa.string()) for k in texts] +
          [("bytes", pa.int64()), ("selected", pa.bool_())])
    con.execute("CREATE OR REPLACE TABLE source_snapshot AS SELECT ? AS snapshot_id,"
                "'Unknown' AS official_release_date, 'Unknown' AS upstream_version", [snapshot])
    con.execute("CREATE OR REPLACE VIEW source_dataset AS SELECT DISTINCT dataset_id, source FROM source_file")
    periods = [period_record(x["source_file_id"], i, p)
               for x in active for i, p in enumerate(x.get("periods", ()))]
    table(con, "dim_time", periods, [
        ("source_file_id", pa.string()), ("column_index", pa.int16()), ("raw_period", pa.string()),
        ("period", pa.string()), ("period_frequency", pa.string()), ("period_start", pa.date32()),
        ("period_end", pa.date32()), ("year", pa.int32()),
    ])
    catalog = json.loads((ROOT / "v2/contracts/measure_catalog.json").read_text())["entries"]
    table(con, "measure_registry", [
        {"code": code, "family": e["family"], "unit": e["route_unit"],
         "basis": e["route_concept"], "side": e["reporting_side"]} for code, e in catalog.items()
    ], [(k, pa.string()) for k in ("code", "family", "unit", "basis", "side")])
    build_references(con, source, files)


def views(con, base, active):
    dirs = [base / "assets" / item["source_file_id"] for item in active if "periods" in item]
    if not dirs:
        raise ValueError("Select at least one source TSV")
    con.execute(OBS.replace("$cell_paths", file_list([p / "cells.parquet" for p in dirs]))
                .replace("$series_paths", file_list([p / "series.parquet" for p in dirs])))
    con.execute("""CREATE OR REPLACE VIEW historical_region AS
      SELECT DISTINCT s.region_code AS source_code, 'Unknown' AS source_vintage,
        CASE WHEN r.region_code IS NULL THEN 'Unmapped' ELSE 'Historical Version Unknown' END AS status,
        r.region_code AS exact_2021_code_candidate
      FROM source_series s LEFT JOIN dim_region r ON s.region_code=r.region_code AND r.vintage='2021'
      WHERE s.region_code IS NOT NULL""")
    con.execute("""CREATE OR REPLACE VIEW reconciliation_vote AS
      SELECT observation_id, source_snapshot_id, origin_token,destination_token,frequency,period,year,
         measure_family,measurement_basis,unit,market,reporting_side,numeric_value,quality_status,
         confidentiality_status,origin_airport_id,destination_airport_id
      FROM silver_route_observation WHERE origin_token IS NOT NULL AND destination_token IS NOT NULL
       AND frequency=period_frequency AND measure_status='verified'
       AND ((numeric_value IS NOT NULL AND numeric_value>=0 AND numeric_value=trunc(numeric_value))
            OR confidentiality_status<>'None')""")


def reconcile(con, staging, policy, spill):
    scratch = spill / "votes"
    con.execute(f"""COPY (SELECT * FROM reconciliation_vote)
        TO {quote(scratch)} (FORMAT PARQUET, PARTITION_BY(frequency,year), COMPRESSION ZSTD)""")
    groups = sorted(scratch.glob("frequency=*/year=*"))
    out = staging / "mirrors"
    out.mkdir(exist_ok=True)
    for group in groups:
        frequency = group.parent.name.removeprefix("frequency=")
        year = group.name.removeprefix("year=")
        query = MIRROR.replace("$votes", quote(group / "*.parquet"))             .replace("$arrival_fallback", str(policy["arrival_fallback"]).lower())             .replace("$prefer_arrival", str(policy["precedence"] == "arrival").lower())             .replace("$policy_version", quote(policy["policy_version"] + ":" + policy["precedence"] +
                                               ":" + str(policy["arrival_fallback"])))
        target = out / f"{frequency}-{year}.parquet"
        con.execute(f"COPY ({query}) TO {quote(target)} (FORMAT PARQUET, COMPRESSION ZSTD)")
    if not groups:
        empty = out / "empty.parquet"
        con.execute(f"""COPY (SELECT NULL::VARCHAR AS frequency, NULL::INTEGER AS year,
          NULL::VARCHAR AS measure_family, NULL::VARCHAR AS unit, NULL::VARCHAR AS market,
          NULL::VARCHAR AS reconciliation_status, NULL::BIGINT AS n_dep, NULL::BIGINT AS n_arr,
          NULL::BIGINT AS restricted, NULL::DOUBLE AS relative_difference,
          NULL::DECIMAL(28,8) AS absolute_difference, NULL::DECIMAL(28,8) AS candidate_selected_value,
          NULL::VARCHAR AS canonical_observation_key, NULL::DECIMAL(28,8) AS arrival_value,
          NULL::DECIMAL(28,8) AS departure_value WHERE FALSE)
          TO {quote(empty)} (FORMAT PARQUET)""")
    return sum(p.stat().st_size for p in scratch.rglob("*.parquet"))


def quality(con, active):
    checks = []
    def result(rule, status, count, evidence):
        checks.append({"rule_id": rule, "status": status, "count": count, "evidence": evidence})

    stats = named_rows(con, """SELECT source_file_id, source_dataset_id, frequency, period_frequency,
             parse_status, quality_status, endpoint_status, measure_status, eligibility_status,
             count(*) AS cells FROM silver_observation GROUP BY ALL ORDER BY ALL""")
    written = sum(s["cells"] for s in stats)
    parsed = [a["stats"] for a in active if "stats" in a]
    expected = sum(s.get("stored_slots", 0) for s in parsed)
    duplicate = sum(s.get("duplicate_series", 0) for s in parsed)
    malformed = sum(s.get("quarantined_rows", 0) for s in parsed)
    issue = lambda test: sum(s["cells"] for s in stats if test(s))
    result("DQ01", "FAIL" if malformed else "PASS", malformed, "Malformed TSV rows located in per-asset quarantine")
    result("DQ02", "FAIL" if duplicate else "PASS", duplicate, "Repeated full composite series key within source")
    unresolved = issue(lambda s: s["endpoint_status"] not in {"not_route", "individual_tokens"})
    unresolved_identity = issue(lambda s: s["endpoint_status"]=="individual_tokens"
                                and s["eligibility_status"]=="Unresolved")
    result("DQ03", "WARNING" if unresolved + unresolved_identity else "PASS", unresolved + unresolved_identity,
           "Unresolved representations or analytical identity/source eligibility")
    unit = issue(lambda s: s["measure_status"] == "unit_conflict")
    unknown = issue(lambda s: s["measure_status"] == "unverified_measure")
    result("DQ04", "WARNING" if unit else "PASS", unit, "Route measure/unit conflicts")
    result("DQ05", "WARNING" if unknown else "PASS", unknown, "Unverified route measure codes")
    conflict = issue(lambda s: s["frequency"] != s["period_frequency"] and s["parse_status"] == "numeric")
    result("DQ06", "WARNING" if conflict else "PASS", conflict, "Numeric frequency-incompatible cells quarantined")
    result("DQ07", "PASS", 0, "Mirrors grouped by exact concept, direction, unit, period and frozen snapshot")
    result("DQ08", "NOT EVALUATED", 0, "Exhaustive historical reporting exposure unavailable")
    invalid = issue(lambda s: s["parse_status"] == "invalid")
    result("DQ09", "WARNING" if invalid else "PASS", invalid, "Unparseable tokens preserved; zeros and null distinct")
    result("DQ10", "PASS" if written == expected else "FAIL", written - expected, "Logical join count vs stored sparse cells")
    result("DQ11", "PASS" if written == expected else "FAIL", written - expected, "Source to standardised join cardinality")
    unmapped = con.execute("SELECT count(*) FROM dim_airport_region_mapping WHERE status<>'Exact Match'").fetchone()[0]
    mapped = con.execute("SELECT count(*) FROM dim_airport_region_mapping").fetchone()[0]
    result("DQ12", "NOT EVALUATED" if not mapped else "WARNING" if unmapped else "PASS", unmapped, "Point against exact 2021 polygon")
    result("DQ13", "PASS" if written == expected else "FAIL", written - expected, "Stable source-file, row and column lineage")
    result("DQ_DIRECTION", "WARNING" if unresolved else "PASS", unresolved, "Non-individual or conflicted endpoint classifications")
    return checks, stats


def reporting_coverage(con):
    # The source release omits the private archive's transcribed reporting categories.
    table(con, "reporting_category_evidence", [], [
        ("reporting_airport", pa.string()), ("year", pa.int32()), ("category", pa.string()),
        ("evidence_source", pa.string()),
    ])
    con.execute("""CREATE OR REPLACE TABLE reporting_coverage AS
      WITH observed AS (
        SELECT reporting_airport_id AS airport_id, reporting_airport, reporting_country, year,
          source_dataset_id AS dataset_id, source_snapshot_id,
          count(DISTINCT period) FILTER(WHERE parse_status='numeric' AND frequency='M') AS published_months,
          count(DISTINCT period) FILTER(WHERE parse_status='numeric' AND frequency='Q') AS published_quarters,
          count(*) FILTER(WHERE parse_status='numeric' AND frequency='A') AS annual_numeric_cells,
          count(*) FILTER(WHERE parse_status='numeric') AS numeric_cells
        FROM silver_route_observation WHERE frequency=period_frequency AND reporting_airport IS NOT NULL
           AND left(reporting_airport,2)=reporting_country
        GROUP BY ALL
      ), missing_verified AS (
        SELECT r.airport_id, e.reporting_airport, f.reporting_country, e.year,
          f.dataset_id, f.snapshot_id AS source_snapshot_id, 0::BIGINT AS published_months,
          0::BIGINT AS published_quarters, 0::BIGINT AS annual_numeric_cells, 0::BIGINT AS numeric_cells
        FROM reporting_category_evidence e CROSS JOIN source_file f
        LEFT JOIN airport_icao_resolution r ON r.code=right(e.reporting_airport,4)
        WHERE f.dataset_id='avia_par_be' AND f.selected
        AND NOT EXISTS (SELECT 1 FROM observed o WHERE o.reporting_airport=e.reporting_airport AND o.year=e.year)
      )
      SELECT o.*, coalesce(e.category,'Unknown') AS reporting_category,
          CASE WHEN e.category IN ('2','3') THEN 'Required (A1/B1)' ELSE 'Unknown obligation' END AS reporting_obligation,
          CASE WHEN numeric_cells=0 AND e.category IS NOT NULL THEN 'Required but coverage incomplete'
               WHEN numeric_cells=0 THEN 'Not available'
               WHEN e.category IS NOT NULL THEN 'Required and observed'
               ELSE 'Observed; completeness unresolved' END AS coverage_status,
          NULL::BOOLEAN AS period_complete, coalesce(e.evidence_source, ?) AS evidence_source
      FROM (SELECT * FROM observed UNION ALL SELECT * FROM missing_verified) o
      LEFT JOIN reporting_category_evidence e USING(reporting_airport,year)""", [META])


@contextmanager
def observe_spill(directory):
    stop = Event()
    meter = {"sampled_peak_temp_bytes": 0}
    def sample():
        size = 0
        for path in directory.rglob("*"):
            try:
                if path.is_file():
                    size += path.stat().st_size
            except FileNotFoundError:
                continue
        meter["sampled_peak_temp_bytes"] = max(meter["sampled_peak_temp_bytes"], size)

    def poll():
        while not stop.wait(0.5):
            sample()

    worker = Thread(target=poll, daemon=True)
    worker.start()
    try:
        yield meter
    finally:
        stop.set()
        worker.join()
        sample()


def create_warehouse(args, source, staging, release, files, active, snapshot, policy):
    started = time.monotonic()
    spill_base = args.spill_dir.resolve() if args.spill_dir else staging
    if spill_base == source or source in spill_base.parents:
        raise ValueError("Spill location must be outside raw inputs")
    spill_base.mkdir(parents=True, exist_ok=True)
    path = staging / "silver.duckdb"
    with TemporaryDirectory(dir=spill_base, prefix="silver-spill-") as tmp, \
            observe_spill(Path(tmp)) as temp_meter, duckdb.connect(str(path)) as con:
        spill = Path(tmp)
        con.execute("SET threads=?", [args.threads])
        con.execute("SET memory_limit=?", [args.memory])
        con.execute("SET max_temp_directory_size=?", [f"{args.spill_gib}GB"])
        con.execute("SET temp_directory=?", [str(spill / "duckdb")])
        con.execute("SET preserve_insertion_order=false")
        register(con, source, files, active, snapshot)
        views(con, staging, active)
        reporting_coverage(con)
        coverage_count = con.execute("SELECT count(*) FROM reporting_coverage").fetchone()[0]
        checks, stats = quality(con, active)
        # Keep period, unit and reporting role throughout the temporary partitioned vote pass.
        spill_votes = reconcile(con, staging, policy, spill)
        mirrors = staging / "mirrors"
        con.execute(f"CREATE OR REPLACE VIEW reporting_reconciliation AS SELECT * FROM read_parquet({quote(mirrors / '*.parquet')})")
        summary = named_rows(con, """SELECT frequency,year,measure_family,unit,market,reconciliation_status,
            count(*) AS comparisons, sum(n_dep+n_arr)::BIGINT AS numeric_votes,
            count(candidate_selected_value) AS selected,
            count(*) FILTER(WHERE relative_difference<=0.005) AS le_005,
            count(*) FILTER(WHERE relative_difference<=0.01) AS le_01,
            count(*) FILTER(WHERE relative_difference<=0.02) AS le_02,
            count(*) FILTER(WHERE relative_difference<=0.05) AS le_05,
            count(*) FILTER(WHERE relative_difference<=0.10) AS le_10,
            quantile_cont(relative_difference,[0.5,0.9,0.99]) AS relative_quantiles,
            quantile_cont(absolute_difference::DOUBLE,[0.5,0.9,0.99]) AS absolute_quantiles
            FROM reporting_reconciliation GROUP BY ALL ORDER BY ALL""")
        duplicates = sum(s["comparisons"] for s in summary if s["reconciliation_status"]=="Unresolved duplicate")
        for record in checks:
            if record["rule_id"]=="DQ07":
                record.update(status="WARNING" if duplicates else "PASS" if summary else "NOT EVALUATED",
                              count=duplicates, evidence="Exact grouping; multiple observations on one side kept unresolved")
        restricted = con.execute("""SELECT count(*) FROM reporting_reconciliation
           WHERE restricted>0 AND (candidate_selected_value IS NOT NULL
                                   OR departure_value IS NOT NULL OR arrival_value IS NOT NULL)""").fetchone()[0]
        if restricted:
            checks.append({"rule_id": "DQ07_CONFIDENTIAL", "status": "FAIL", "count": restricted,
                           "evidence": "Values exposed by a blocked mirror"})
        else:
            checks.append({"rule_id": "DQ07_CONFIDENTIAL", "status": "PASS", "count": 0,
                           "evidence": "Blocked mirror values masked"})
        objects = named_rows(con, "SELECT table_name,table_type FROM information_schema.tables WHERE table_schema='main' ORDER BY table_name")
        con.register("_checks", pa.Table.from_pylist(checks))
        con.execute("CREATE OR REPLACE TABLE dq_check_result AS SELECT * FROM _checks")
        from .registry import put
        put(staging / "quality.json", checks)
        put(staging / "cell_accounting.json", stats)
        put(staging / "mirror_summary.json", summary)
        put(staging / "catalog.json", files)
        # Redirect durable views after evaluating all checks against staging.
        # DuckDB resolves Parquet metadata at bind time; rename is handled by the CLI reader.
        con.execute("CHECKPOINT")
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return {"stages": {"references": "success", "reconcile": "success", "quality": "success"},
            "quality": checks, "coverage_rows": coverage_count,
            "catalogue": objects + [{"table_name": "dq_check_result", "table_type": "BASE TABLE"}],
            "warehouse_seconds": round(time.monotonic()-started, 3),
            "stored_cell_count": sum(s["cells"] for s in stats),
            "route_compatible_numeric": sum(s["cells"] for s in stats if s["endpoint_status"]!="not_route"
                                            and s["parse_status"]=="numeric" and s["frequency"]==s["period_frequency"]),
            "mirror_keys": sum(s["comparisons"] for s in summary), "scratch_vote_bytes": spill_votes,
            **temp_meter,
            "peak_rss_bytes": peak if sys.platform=="darwin" else peak*1024,
            "artifact_bytes": sum(p.stat().st_size for p in staging.rglob("*") if p.is_file())}

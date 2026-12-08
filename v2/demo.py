"""Build a self-contained, entirely synthetic Silver-to-Gold walkthrough."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import subprocess
import sys

import duckdb


def write_source(path):
    path.mkdir()
    with (path / "airports.dat").open("w", newline="") as stream:
        writer = csv.writer(stream)
        for i, (code, lat, lon) in enumerate((("QAAA", 49, 3), ("QAAB", 47, 5)), 1):
            writer.writerow([i, code, "Invented airport", "Synthetic", f"AA{chr(64+i)}",
                             code, lat, lon, 0, 0, "U", "UTC", "airport", "fixture"])
    files = {
        "estat_avia_par_be.tsv": (
            "freq,tra_meas,unit,airp_pr\\TIME_PERIOD\t2021\t2022\t2023\t2024\t2024-01\n"
            "A,PAS_CRD_DEP,PAS,BE_QAAA_FR_QAAB\t100\t120\t130\t160\t: \n"
            "A,PAS_CRD_ARR,PAS,BE_QAAA_FR_QAAB\t: \t: \t25\t: \t: \n"
            "M,PAS_CRD_DEP,PAS,BE_QAAA_FR_QAAB\t: \t: \t: \t: \t14\n"
        ),
        "estat_avia_par_fr.tsv": (
            "freq,tra_meas,unit,airp_pr\\TIME_PERIOD\t2021\t2022\t2023\t2024\n"
            "A,PAS_CRD_ARR,PAS,FR_QAAB_BE_QAAA\t100\t119\t150\t: \n"
        ),
        "estat_avia_pana.tsv": (
            "freq,unit,tra_meas,rep_airp\\TIME_PERIOD\t2021\t2022\n"
            "A,PAS,PAS_CRD,BE_QAAA\t500\t600\n"
        ),
        "estat_tran_r_avpa_nm.tsv": (
            "freq,unit,tra_meas,geo\\TIME_PERIOD\t2021\t2022\n"
            "A,THS_PAS,PAS_CRD,BE00\t10\t12\n"
        ),
        "estat_nama_10r_3gdp.tsv": (
            "freq,unit,geo\\TIME_PERIOD\t2021\t2022\n"
            "A,PPS_EU27_2020_HAB,BE00\t1000\t1100\n"
            "A,EUR_HAB,BE00\t900\t950\n"
        ),
    }
    for name, content in files.items():
        (path / name).write_text(content, encoding="utf-8")
    return {"files": {p.name: {"bytes":p.stat().st_size,"source":"invented demo",
                              "sha256":hashlib.sha256(p.read_bytes()).hexdigest()}
                      for p in sorted(path.iterdir())}}


def invoke(name, *args):
    completed = subprocess.run([sys.executable,"-m",name,*map(str,args)],
                               capture_output=True,text=True)
    if completed.returncode:
        raise RuntimeError(completed.stderr or completed.stdout)
    return Path(completed.stdout.strip().splitlines()[-1])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="new directory for synthetic inputs and results")
    options = parser.parse_args()
    output = options.output.resolve()
    output.mkdir(mode=0o700,parents=True,exist_ok=False)
    raw = output/"synthetic"
    manifest = output/"manifest.json"
    manifest.write_text(json.dumps(write_source(raw),indent=2)+"\n",encoding="utf-8")
    limits = ("--threads",1,"--memory","256MB","--min-free-gib",0)
    silver = invoke("v2.silver.cli","--source",raw,"--manifest",manifest,
                    "--output",output/"silver",*limits,"build-silver")
    gold = invoke("v2.gold.cli","--silver",silver,"--output",output/"gold",*limits,"build")
    with duckdb.connect(str(gold/"gold.duckdb"),read_only=True) as db:
        expected=[(2021,100),(2022,120),(2023,25),(2024,160)]
        route_query = """SELECT year,passengers_carried FROM vw_route_year
                         WHERE passengers_carried IS NOT NULL ORDER BY year"""
        rows = db.execute(route_query).fetchall()
        checks=json.loads((gold/"quality.json").read_text())
        if rows!=expected or any(c["status"]=="FAIL" for c in checks):
            raise RuntimeError("Synthetic counts or quality checks differed from the walkthrough")
        if db.execute("SELECT count(*) FROM route_annual_decision WHERE decision='hold_difference'").fetchone()[0]!=1:
            raise RuntimeError("The invented dual-end disagreement was not isolated")
    print(json.dumps({"silver":str(silver),"gold":str(gold),"route_example_sql":route_query,
                      "route_example_rows":rows,"quality_checks_passed":sum(c["status"]=="PASS" for c in checks)},
                     indent=2,default=str))


if __name__=="__main__":
    main()

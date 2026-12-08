"""Bounded scan of the frozen snapshot and temporary candidate reconciliation."""
import argparse
import csv
import hashlib
import json
import re
import resource
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EU = set("AT BE BG CY CZ DE DK EE EL ES FI FR HR HU IE IT LT LU LV MT NL PL PT RO SE SI SK".split())
PAIR = re.compile(r"([A-Z]{2})_([A-Z0-9]{4})_([A-Z]{2})_([A-Z0-9]{4})")
PERIOD = {"A": 4, "Q": 7, "M": 7}
CONTROL = ("estat_tran_r_avpa_nm.tsv", "estat_demo_r_d3dens.tsv", "estat_nama_10r_3gdp.tsv")


def parse_cell(raw):
    parts = raw.split(maxsplit=1)
    if not parts:
        return None, "", "blank"
    value, *flag = parts
    if value == ":":
        return None, flag[0] if flag else "", "unavailable"
    try:
        number = float(value)
        if not (float("-inf") < number < float("inf")):
            raise ValueError
        return number, flag[0] if flag else "", "numeric"
    except ValueError:
        return None, flag[0] if flag else "", "invalid"


def period_matches(freq, period):
    if len(period) != PERIOD.get(freq) or not period[:4].isascii() or not period[:4].isdigit():
        return False
    if freq == "A":
        return True
    suffix = period[4:]
    if freq == "Q":
        return suffix in {"-Q1", "-Q2", "-Q3", "-Q4"}
    return suffix in {"-01", "-02", "-03", "-04", "-05", "-06", "-07", "-08", "-09", "-10", "-11", "-12"}


def direction(first, second, measure):
    if measure.endswith("_DEP"):
        return first, second, "departure"
    if measure.endswith("_ARR"):
        return second, first, "arrival"
    return None, None, "combined"


def market(first, second):
    if first in EU and second in EU:
        return "Domestic EU" if first == second else "Intra-EU"
    return "Extra-EU" if (first in EU) != (second in EU) else "Non-EU"


def verify(root):
    manifest = json.loads((ROOT / "legacy/data_manifest.json").read_text())["files"]
    for name, metadata in manifest.items():
        path = root / name
        with path.open("rb") as source:
            digest = hashlib.file_digest(source, "sha256").hexdigest()
        if path.stat().st_size != metadata["bytes"] or digest != metadata["sha256"]:
            raise ValueError(f"snapshot mismatch: {name}")
    return manifest


def scan_routes(source, names, output, known):
    files = {}
    counts = Counter()
    keys = defaultdict(set)
    coverage = defaultdict(Counter)
    periods_summary = defaultdict(Counter)
    fields = ("dataset_id reporting_country freq time_period unit tra_meas airport_pair reporting_side "
              "origin destination value observation_flag row_no").split()
    with (output / "annual_candidates.csv").open("w", newline="") as out:
        writer = csv.writer(out)
        writer.writerow(fields)
        for name in names:
            country = name[-6:-4].upper()
            file_stats = Counter()
            series = Counter()
            with (source / name).open() as stream:
                raw_header, *periods = stream.readline().rstrip("\r\n").split("\t")
                header = raw_header.split("\\")[0].split(",")
                periods = [p.strip() for p in periods]
                period_info = {f: [(i, p) for i, p in enumerate(periods, 1) if period_matches(f, p)]
                               for f in PERIOD}
                for row_no, line in enumerate(stream, 2):
                    cells = line.rstrip("\r\n").split("\t")
                    values = dict(zip(header, cells[0].split(","), strict=True))
                    freq, unit, measure, pair = (values[k] for k in ("freq", "unit", "tra_meas", "airp_pr"))
                    dims = (freq, unit, measure)
                    series[dims] += 1
                    match = PAIR.fullmatch(pair)
                    code = "unparsed"
                    scope = "unparsed"
                    origin = destination = None
                    if match:
                        c1, a1, c2, a2 = match.groups()
                        first, second = f"{c1}_{a1}", f"{c2}_{a2}"
                        scope = market(c1, c2)
                        if "ZZZZ" in (a1, a2):
                            code = "unknown"
                        elif a1.isalpha() and a2.isalpha():
                            code = "both_in_reference" if {a1, a2} <= known else "outside_reference"
                        else:
                            code = "contains_digits"
                        origin, destination, side = direction(first, second, measure)
                    file_stats["wide_rows"] += 1
                    if len(cells) != len(periods) + 1:
                        raise ValueError(f"ragged row {name}:{row_no}")
                    usable = period_info.get(freq, ())
                    file_stats["structural_slots"] += len(periods) - len(usable)
                    group = coverage[(name, *dims)]
                    group["eligible_slots"] += len(usable)
                    for i, period in usable:
                        raw = cells[i]
                        if raw == ": " or raw == ":":
                            continue
                        value, flag, state = parse_cell(raw)
                        group[state] += 1
                        if flag:
                            counts[("flag", flag, state)] += 1
                        if value is None:
                            continue
                        group["flagged_numeric"] += bool(flag)
                        group["zero"] += value == 0
                        counts[("code", code)] += 1
                        counts[("market", scope)] += 1
                        counts[("frequency_market", freq, scope)] += 1
                        periods_summary[(name, *dims, period)]["numeric"] += 1
                        if freq == "A" and match:
                            keys["raw_ordered_pair"].add((first, second))
                            keys["unordered_pair"].add(tuple(sorted((first, second))))
                            if origin and code in {"both_in_reference", "outside_reference"} and c1 == country and a1 != a2:
                                if not value.is_integer() or value < 0:
                                    file_stats["annual_non_count"] += 1
                                    continue
                                writer.writerow((name[6:-4], country, freq, period, unit, measure, pair,
                                                 side, origin, destination, int(value), flag, row_no))
                                file_stats["annual_candidate_rows"] += 1
                            elif measure.endswith(("_ARR", "_DEP")):
                                file_stats["annual_directional_excluded"] += 1
                    # A numeric value in an incompatible period must not vanish from QA.
                    if any(cells[i] and not cells[i].startswith(":") for i, _ in period_info["A"] if freq != "A"):
                        file_stats["rows_with_cross_frequency_tokens"] += 1
                files[name] = {"header": header, "periods": periods, "stats": dict(file_stats),
                               "series": [[*k, n] for k, n in sorted(series.items())]}
            print(name, dict(file_stats), flush=True)
    by_group = []
    for (name, freq, unit, measure), group in sorted(coverage.items()):
        group["unavailable"] = group["eligible_slots"] - group["numeric"] - group["blank"] - group["invalid"]
        present = [p for p in files[name]["periods"] if (name, freq, unit, measure, p) in periods_summary]
        by_group.append({"dataset_id": name[6:-4], "reporting_country": name[-6:-4].upper(),
                         "freq": freq, "unit": unit, "tra_meas": measure, **group,
                         "observed_periods": present})
    with (output / "route_period_counts.csv").open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["file", "freq", "unit", "tra_meas", "period", "numeric"])
        writer.writerows((*k, v["numeric"]) for k, v in sorted(periods_summary.items()))
    return {"files": files, "groups": by_group, "counts": [[*k, v] for k, v in sorted(counts.items())],
            "pair_counts": {k: len(v) for k, v in keys.items()}}


def process(source, output):
    start = time.monotonic()
    manifest = verify(source)
    airport_path = source / "airports.dat"
    with airport_path.open(newline="") as stream:
        known = {row[5] for row in csv.reader(stream) if re.fullmatch("[A-Z]{4}", row[5])}
    result = scan_routes(source, sorted(n for n in manifest if n.startswith("estat_avia_par_")), output, known)
    (output / "route_profile.json").write_text(json.dumps(result, indent=2))
    (output / "verified_assets.json").write_text(json.dumps(manifest, indent=2, ensure_ascii=False))
    print("scan_seconds", round(time.monotonic()-start, 3), "ru_maxrss", resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=ROOT / "data")
    parser.add_argument("--output", type=Path, default=ROOT / "results/v2a")
    args = parser.parse_args()
    source, output = args.source.resolve(), args.output.resolve()
    if output == source or source in output.parents or output in source.parents:
        parser.error("output and input must be disjoint")
    output.mkdir(parents=True, exist_ok=True)
    process(source, output)


if __name__ == "__main__":
    main()

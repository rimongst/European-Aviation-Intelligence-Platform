"""Lossless sparse TSV projection with explicit row and column coordinates."""
from collections import Counter
import json
from pathlib import Path
import re
import time

import pyarrow as pa
import pyarrow.parquet as pq

CELL = pa.schema([("source_row", pa.int32()), ("column_index", pa.int16()), ("raw_value", pa.string())])
SERIES = pa.schema([
    ("source_row", pa.int32()), ("source_key", pa.string()), ("dimensions", pa.string()),
    ("frequency", pa.string()), ("unit", pa.string()), ("transport_measure", pa.string()),
    ("raw_airport_pair", pa.string()), ("region_code", pa.string()), ("airport_token", pa.string()),
    ("infrastructure_type", pa.string()),
])


def header(line):
    key, *periods = line.rstrip("\r\n").split("\t")
    if not key.endswith("\\TIME_PERIOD"):
        raise ValueError("Missing composite TIME_PERIOD header")
    dimensions = key.removesuffix("\\TIME_PERIOD").split(",")
    clean = [period.strip() for period in periods]
    if (not periods or len(periods) > 32767 or len(set(clean)) != len(clean)
            or len(set(dimensions)) != len(dimensions) or "freq" not in dimensions
            or not all(re.fullmatch(r"[0-9]{4}(?:-(?:Q[1-4]|0[1-9]|1[0-2]))?", p) for p in clean)):
        raise ValueError("Invalid or duplicate dimensions or time columns")
    return dimensions, periods


def project_file(path, directory, batch_size):
    start = time.monotonic()
    directory.mkdir()
    stats = Counter()
    cells = [[], [], []]
    series = []
    null_cell = ": "
    groups = set()
    with (directory / "quarantine.jsonl").open("w") as quarantine,          pq.ParquetWriter(directory / "cells.parquet", CELL, compression="zstd") as cell_writer,          pq.ParquetWriter(directory / "series.parquet", SERIES, compression="zstd") as series_writer,          path.open(encoding="utf-8") as source:
        dimensions, periods = header(source.readline())
        width = len(periods)
        for row, line in enumerate(source, start=2):
            stats["source_rows"] += 1
            key, *values = line.rstrip("\r\n").split("\t")
            parts = key.split(",")
            if len(values) != width or len(parts) != len(dimensions) or not all(parts):
                stats["quarantined_rows"] += 1
                stats["quarantined_slots"] += len(values)
                quarantine.write(json.dumps({"source_row": row, "reason": "malformed_width_or_key",
                                             "raw_row": line.rstrip("\r\n")}) + "\n")
                continue
            fields = dict(zip(dimensions, parts))
            stats["valid_rows"] += 1
            if key in groups:
                stats["duplicate_series"] += 1
            groups.add(key)
            series.append({
                "source_row": row, "source_key": key, "dimensions": json.dumps(fields, separators=(",", ":")),
                "frequency": fields["freq"], "unit": fields.get("unit"),
                "transport_measure": fields.get("tra_meas"), "raw_airport_pair": fields.get("airp_pr"),
                "region_code": fields.get("geo"), "airport_token": fields.get("rep_airp"),
                "infrastructure_type": fields.get("tra_infr"),
            })
            if len(series) >= 8192:
                series_writer.write_table(pa.Table.from_pylist(series, schema=SERIES))
                series.clear()
            for index, value in enumerate(values):
                if value == null_cell:
                    continue
                cells[0].append(row)
                cells[1].append(index)
                cells[2].append(value)
            if len(cells[0]) >= batch_size:
                cell_writer.write_table(pa.Table.from_arrays(cells, schema=CELL))
                stats["stored_slots"] += len(cells[0])
                cells = [[], [], []]
        if cells[0]:
            cell_writer.write_table(pa.Table.from_arrays(cells, schema=CELL))
            stats["stored_slots"] += len(cells[0])
        if series:
            series_writer.write_table(pa.Table.from_pylist(series, schema=SERIES))
    stats["valid_slots"] = stats["valid_rows"] * width
    stats["implicit_colon_slots"] = stats["valid_slots"] - stats["stored_slots"]
    result = {"fields": dimensions, "periods": periods, "stats": dict(stats),
              "seconds": round(time.monotonic() - start, 3),
              "output_bytes": sum(p.stat().st_size for p in directory.iterdir())}
    (directory / "asset.json").write_text(json.dumps(result, indent=2))
    return result

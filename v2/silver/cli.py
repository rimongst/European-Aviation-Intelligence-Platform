"""Private, read-only-source Silver data workflow."""
import argparse
import json
from pathlib import Path
import sys

from v2.profiling import ROOT
from .registry import build, source_catalog, standardise


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=ROOT / "data")
    parser.add_argument("--manifest", type=Path, help="input asset manifest")
    parser.add_argument("--output", type=Path, default=ROOT / "results/v2b")
    parser.add_argument("--only", action="append", default=[], metavar="ASSET")
    parser.add_argument("--threads", type=int, default=2)
    parser.add_argument("--memory", default="1536MB")
    parser.add_argument("--spill-dir", type=Path)
    parser.add_argument("--spill-gib", type=int, default=16)
    parser.add_argument("--min-free-gib", type=float, default=8)
    parser.add_argument("--batch-size", type=int, default=131072)
    parser.add_argument("--precedence", choices=["departure","arrival"], default="departure")
    parser.add_argument("--no-arrival-fallback", action="store_true")
    commands = parser.add_subparsers(dest="command", required=True)
    for command in ("inspect", "validate", "ingest", "standardise", "reconcile", "build-silver"):
        commands.add_parser(command)
    for command in ("report", "quality-check", "query"):
        sub = commands.add_parser(command)
        sub.add_argument("release", type=Path)
        if command == "query":
            sub.add_argument("sql")
    args = parser.parse_args(argv)
    try:
        if args.command in {"inspect", "validate", "ingest", "standardise", "reconcile", "build-silver"} and args.manifest is None:
            parser.error("--manifest is required for input and build commands")
        if not (1 <= args.threads <= 16 and 1 <= args.batch_size <= 1_000_000 and args.spill_gib > 0
                and args.min_free_gib >= 0):
            raise ValueError("Invalid resource limits")
        if args.command in {"inspect", "validate", "ingest"}:
            records = source_catalog(args.source.resolve(), args.manifest)
            if args.command == "inspect":
                print(json.dumps({"assets": len(records), "bytes": sum(x["bytes"] for x in records)}))
            else:
                print(json.dumps(records, indent=2))
        elif args.command == "standardise":
            standardise(args)
        elif args.command in {"reconcile", "build-silver"}:
            build(args)
        elif args.command == "query":
            import duckdb
            with duckdb.connect(str(args.release / "silver.duckdb"), read_only=True) as con:
                data = con.execute(args.sql)
                print(json.dumps({"columns": [c[0] for c in data.description],
                                  "rows": data.fetchmany(1000)}, default=str))
        else:
            name = "quality.json" if args.command == "quality-check" else "run.json"
            print((args.release / name).read_text())
    except Exception as exc:
        print(f"{type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

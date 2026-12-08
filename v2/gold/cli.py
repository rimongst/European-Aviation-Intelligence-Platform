"""Build and query the private Silver-to-Gold archive."""
import argparse
import json
from pathlib import Path
import sys

import duckdb

from v2.profiling import ROOT
from .build import build, silver_receipt


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--silver",type=Path,help="published Silver directory")
    parser.add_argument("--reference",type=Path)
    parser.add_argument("--output",type=Path,default=ROOT/"results/v2c")
    parser.add_argument("--threads",type=int,default=2)
    parser.add_argument("--memory",default="1536MB")
    parser.add_argument("--spill-gib",type=int,default=12)
    parser.add_argument("--min-free-gib",type=float,default=8)
    commands=parser.add_subparsers(dest="command",required=True)
    commands.add_parser("verify-silver")
    commands.add_parser("build")
    commands.add_parser("report").add_argument("release",type=Path)
    query=commands.add_parser("query")
    query.add_argument("release",type=Path)
    query.add_argument("sql")
    args=parser.parse_args()
    try:
        if args.command in {"build","verify-silver"} and args.silver is None:
            parser.error("--silver is required for build and verify-silver")
        if not 1<=args.threads<=16 or args.spill_gib<=0 or args.min_free_gib<0:
            raise ValueError("Invalid resource limits")
        if args.command=="verify-silver":
            print(json.dumps(silver_receipt(args.silver),indent=2))
        elif args.command=="build":
            build(args)
        elif args.command=="report":
            print((args.release/"summary.json").read_text())
        else:
            with duckdb.connect(str(args.release/"gold.duckdb"),read_only=True,
                                config={"enable_external_access":"false"}) as con:
                statements=con.extract_statements(args.sql)
                if len(statements)!=1 or statements[0].type!=duckdb.StatementType.SELECT:
                    raise ValueError("Provide exactly one SELECT query")
                result=con.execute(args.sql)
                print(json.dumps({"columns":[c[0] for c in result.description],"rows":result.fetchmany(1000)},
                                 default=str))
    except Exception as exc:
        print(f"{type(exc).__name__}: {exc}",file=sys.stderr)
        return 1
    return 0


if __name__=="__main__":
    sys.exit(main())

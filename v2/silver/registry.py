"""Frozen input registration, checkpointed Parquet projection and publication."""
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import time
from uuid import uuid4

from v2.profiling import ROOT
from .parsing import project_file

def utc():
    return datetime.now(timezone.utc).isoformat()


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def checksum(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def put(path, data):
    tmp = path.with_suffix(".pending")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")
    tmp.replace(path)


def source_catalog(root, manifest):
    expected = json.loads(manifest.read_text())["files"]
    result = []
    for name, metadata in sorted(expected.items()):
        path = root / name
        if Path(name).name != name or path.is_symlink() or not path.is_file():
            raise ValueError(f"Unsafe or missing asset {name}")
        actual = sha(path)
        if path.stat().st_size != metadata["bytes"] or actual != metadata["sha256"]:
            raise ValueError(f"Archive mismatch {name}")
        country = path.stem.rsplit("_", 1)[-1].upper() if name.startswith("estat_avia_par_") else None
        result.append({"source_file_id": checksum([name, actual]), "filename": name,
                       "dataset_id": path.stem.removeprefix("estat_"), "reporting_country": country,
                       "acquired_at": "Unknown", "upstream_version": "Unknown",
                       "authorization": "Not assessed for redistribution", "publication": "Local restricted",
                       **metadata})
    if not result:
        raise ValueError("Snapshot has no registered source assets")
    return result


def code_fingerprints():
    files = sorted(Path(__file__).parent.glob("*.py")) + sorted(Path(__file__).parent.glob("*.sql"))
    files.extend([ROOT / "v2/contracts/measure_catalog.json", ROOT / "v2/requirements.lock.txt"])
    return {p.relative_to(ROOT).as_posix(): sha(p) for p in files}


def commit():
    if not (ROOT / ".git").exists():
        return os.environ.get("AIRLINE_BUILD_COMMIT")
    head = subprocess.run(["git", "-C", str(ROOT), "rev-parse", "--verify", "--quiet", "HEAD"],
                          capture_output=True, text=True)
    if head.returncode != 1:
        head.check_returncode()
    return head.stdout.strip() or None


def project_sources(source, output, entries, args, links=None):
    """Reuse completed projections across releases while keeping input hashes immutable."""
    import fcntl

    parser_id = sha(Path(__file__).with_name("parsing.py"))
    cache = output / ".asset-cache" / parser_id
    cache.mkdir(parents=True, exist_ok=True)
    if links:
        links.mkdir(exist_ok=True)
    for entry in entries:
        name = entry["filename"]
        if not name.endswith(".tsv"):
            continue
        key = entry["source_file_id"]
        final = cache / key
        with (cache / (key + ".lock")).open("w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if not (final / "asset.json").is_file():
                if shutil.disk_usage(output).free < args.min_free_gib * 1024**3:
                    raise ValueError("Insufficient disk before next asset")
                pending = cache / (key + "." + uuid4().hex)
                facts = project_file(source / name, pending, args.batch_size)
                pending.rename(final)
                print(name, facts["stats"], facts["seconds"], flush=True)
            entry.update(json.loads((final / "asset.json").read_text()))
            if links:
                link = links / key
                if not link.exists():
                    link.symlink_to(os.path.relpath(final, links), target_is_directory=True)
                if link.resolve() != final:
                    raise ValueError("Checkpoint points to a different source projection")


def standardise(args):
    source, output = args.source.resolve(), args.output.resolve()
    if (source == output or output in source.parents or source in output.parents
            or output == ROOT or (ROOT / "data") == output or (ROOT / "data") in output.parents):
        raise ValueError("Input and output roots must be isolated")
    entries = source_catalog(source, args.manifest)
    if set(args.only) - {x["filename"] for x in entries}:
        raise ValueError("An --only asset is not in the snapshot")
    active = [x for x in entries if not args.only or x["filename"] in args.only]
    project_sources(source, output, active, args)
    print(f"Completed private sparse projections for {len(active)} registered assets", flush=True)


def existing_release(path):
    state = json.loads((path / "run.json").read_text())
    records = json.loads((path / "artifacts.json").read_text())
    if (state["status"] != "success" or state["stages"].get("post_hash") != "success"
            or len(records) != state["artifact_count"]
            or not any(row["path"] == "silver.duckdb" for row in records)):
        raise ValueError("Existing Silver release state is inconsistent")
    for row in records:
        relative = Path(row["path"])
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError("Invalid existing Silver artifact path")
        item = path / relative
        if not item.is_file() or item.stat().st_size != row["bytes"] or sha(item) != row["sha256"]:
            raise ValueError(f"Existing Silver artifact failed verification: {relative}")
    print(path, flush=True)
    return path


def build(args):
    from .warehouse import create_warehouse
    source, output = args.source.resolve(), args.output.resolve()
    if (source == output or output in source.parents or source in output.parents
            or output == ROOT or (ROOT / "data") == output or (ROOT / "data") in output.parents):
        raise ValueError("Input and output roots must be isolated")
    output.mkdir(parents=True, exist_ok=True)
    if shutil.disk_usage(output).free < args.min_free_gib * 1024**3:
        raise ValueError("Insufficient free disk for Silver")
    files = source_catalog(source, args.manifest)
    input_identity = [[x["filename"], x["sha256"]] for x in files]
    snapshot = checksum(input_identity)
    selected = {name for name in args.only}
    if selected - {x["filename"] for x in files}:
        raise ValueError("An --only asset is not in the snapshot")
    active = [x for x in files if not selected or x["filename"] in selected]
    fingerprints = code_fingerprints()
    policy = {"arrival_fallback": not args.no_arrival_fallback, "precedence": args.precedence,
              "policy_version": "v2b-proposed-1"}
    build_id = checksum([snapshot, fingerprints, sorted(selected), policy])[:24]
    release = output / build_id
    if release.exists():
        return existing_release(release)
    staging = output / ("." + build_id + ".work")
    staging.mkdir(exist_ok=True)
    # Lock automatically releases on process exit, including SIGKILL.
    import fcntl
    with (staging / "lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if release.exists():
            return existing_release(release)
        history = staging / "attempts"
        history.mkdir(exist_ok=True)
        attempt = uuid4().hex
        state = {"run_id": attempt, "build_id": build_id, "snapshot_id": snapshot, "code_commit": commit(),
                 "fingerprints": fingerprints, "started_at": utc(), "status": "running",
                 "policy": policy, "selected_scope": sorted(selected), "source_root": str(source),
                 "limits": {"threads": args.threads, "memory": args.memory, "spill_gib": args.spill_gib,
                            "batch_size": args.batch_size}, "stages": {"ingest": "success"}}
        log = history / f"{attempt}.json"
        put(log, state)
        start = time.monotonic()
        try:
            project_sources(source, output, active, args, staging / "assets")
            for entry in active:
                entry["snapshot_id"] = snapshot
            state["stages"]["standardise"] = "success"
            put(log, state)
            # Database view paths refer to the final name. Work is unpublished until checks finish.
            reports = create_warehouse(args, source, staging, release, files, active, snapshot, policy)
            state["stages"].update(reports.pop("stages"))
            state.update(reports)
            if any(row["status"] == "FAIL" for row in state["quality"]):
                raise ValueError("Blocking DQ failure")
            source_catalog(source, args.manifest)
            inventory = []
            for path in sorted(staging.rglob("*")):
                if path.is_file() and (path.suffix in {".parquet", ".duckdb"}):
                    inventory.append({"path": path.relative_to(staging).as_posix(),
                                      "bytes": path.stat().st_size, "sha256": sha(path)})
            for entry in active:
                if "periods" not in entry:
                    continue
                folder = staging / "assets" / entry["source_file_id"]
                for path in sorted(folder.glob("*.parquet")):
                    inventory.append({"path": path.relative_to(staging).as_posix(),
                                      "bytes": path.stat().st_size, "sha256": sha(path)})
            state["artifact_count"] = len(inventory)
            state["parquet_and_catalog_bytes"] = sum(x["bytes"] for x in inventory)
            put(staging / "artifacts.json", inventory)
            state["stages"]["post_hash"] = "success"
            state.update(status="success", finished_at=utc(), seconds=round(time.monotonic()-start, 3))
            put(log, state)
            put(staging / "run.json", state)
            release.symlink_to(staging.name, target_is_directory=True)
            print(release, flush=True)
            return release
        except BaseException as exc:
            state.update(status="failed", finished_at=utc(), error=f"{type(exc).__name__}: {exc}")
            put(log, state)
            raise

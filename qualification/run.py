"""Run from the repository root after building both release manifests."""
import json
import os
import platform
from pathlib import Path
import statistics
import subprocess
import tempfile

OUT = Path("results")
OUT.mkdir(exist_ok=True)
EXE = ".exe" if os.name == "nt" else ""
DRIVER = Path("qualification/target/release/chronos-qualification" + EXE)
EXAMPLES = Path("target/release/examples")


def run(*args):
    return subprocess.check_output(args, text=True).strip()


def save(name, value):
    (OUT / name).write_text(json.dumps(value, indent=2, allow_nan=False), encoding="utf-8")


def measure(exe, *args):
    fields = {}
    for line in run(exe, *map(str, args)).splitlines():
        key, value = line.split("=", 1)
        fields[key] = (value if key == "sqlite_version" else
                       float(value) if key.endswith("_seconds") else int(value))
    return fields


def main():
    sha = run("git", "rev-parse", "HEAD")
    if os.getenv("GITHUB_SHA", sha) != sha:
        raise RuntimeError("checkout does not match workflow commit")
    hardware = (run("powershell", "-NoProfile", "-Command",
                    "Get-CimInstance Win32_Processor | Format-List Name,NumberOfLogicalProcessors; "
                    "(Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory")
                if os.name == "nt" else run("lscpu") + "\n" + Path("/proc/meminfo").read_text().splitlines()[0])
    save("environment.json", dict(commit=sha, os=platform.platform(), hardware=hardware,
         rustc=run("rustc", "-Vv"), cargo=run("cargo", "-V"), python=platform.python_version(),
         runner=os.getenv("ImageVersion"), run_id=os.getenv("GITHUB_RUN_ID"),
         durability="Chronos sync_all + persistent checkpoints, SQLite DELETE/FULL"))
    results = []
    extended = []
    for trial in range(4):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for batch in (1000, 10000):
                pair = {}
                for engine in (("chronos", "sqlite") if trial % 2 == 0 else ("sqlite", "chronos")):
                    path = root / f"{engine}-{batch}"
                    args = engine, path, 100000, batch
                    write = measure(DRIVER, *args, "write")
                    recovery = measure(DRIVER, *args, "recover")
                    size = write["db_bytes"] + write.get("index_bytes", 0)
                    pair[engine] = write["digest"]
                    record = dict(trial=trial, engine=engine, rows=100000, batch=batch,
                                  write=write, recovery=recovery, total_bytes=size,
                                  storage_amplification=size / 1600000)
                    results.append(record)
                    save("samples.json", results)
                    print(record, flush=True)
                if pair["sqlite"] != pair["chronos"]:
                    raise RuntimeError("lookup trace mismatch")
            ext = measure(EXAMPLES / ("extended" + EXE), root / "extended", 10000)
            ext["temporal"] = measure(DRIVER, "temporal", root / "history", 256, 1, "write")
            ext["journal"] = measure(EXAMPLES / ("benchmark" + EXE), root / "journal", 1000000)
            extended.append(ext)
            save("extended.json", extended)
    summary = {}
    for batch in (1000, 10000):
        for engine in ("chronos", "sqlite"):
            rows = [r for r in results if r["engine"] == engine and r["batch"] == batch]
            metrics = {}
            for phase, key in [("write", "insert_ns"), ("write", "lookup_ns"),
                               ("write", "peak_bytes"), ("recovery", "peak_bytes"),
                               ("recovery", "recovery_ns")]:
                values = [r[phase][key] for r in rows]
                metrics[phase + "_" + key] = dict(min=min(values), median=statistics.median(values),
                                                    max=max(values))
            metrics["median_bytes"] = statistics.median(r["total_bytes"] for r in rows)
            summary[f"{engine}-{batch}"] = metrics
    base = summary["chronos-1000"]
    insert = base["write_insert_ns"]["median"] / 1e9
    lookup = base["write_lookup_ns"]["median"] / 1e9
    size = statistics.median(r["index_bytes"] for r in extended)
    targets = {"insert_under_300ms": insert < .3, "lookup_under_300ms": lookup < .3,
               "extended_under_2MB": size < 2000000, "insert_49x": 14.690 / insert >= 49,
               "lookup_20x": 6.170 / lookup >= 20, "index_55x": 110411776 / size >= 55}
    report = dict(commit=sha, measurements=summary, extended_index_bytes=size,
                  historical_ratios=[14.690 / insert, 6.170 / lookup, 110411776 / size],
                  targets=targets, unmet=[k for k, ok in targets.items() if not ok])
    save("summary.json", report)
    print(json.dumps(report, indent=2))
    if os.getenv("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as out:
            print("### Campaign F", sha, file=out)
            print("|Engine and batch|Insert ms|Lookup ms|Reopen ms|Bytes|Peak MiB|", file=out)
            print("|---|---:|---:|---:|---:|---:|", file=out)
            for name, m in summary.items():
                print(f"|{name}|{m['write_insert_ns']['median']/1e6:.2f}|"
                      f"{m['write_lookup_ns']['median']/1e6:.2f}|"
                      f"{m['recovery_recovery_ns']['median']/1e6:.2f}|{m['median_bytes']}|"
                      f"{m['write_peak_bytes']['median']/2**20:.2f}|", file=out)
            print("\nUnmet goals", ", ".join(report["unmet"]) or "none", file=out)


if __name__ == "__main__":
    main()

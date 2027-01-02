"""Read-only continuity check. Never spawns processes, resumes or changes data."""
import csv
import json
import os
from pathlib import Path
import sys
import time

from monitor import check, process
from faults import require
from verify import get


def status(directory):
    os.chdir(directory)
    cfg = get("config")
    require(not any(Path(p).exists() for p in ("STOP", "failure.txt", "first-error.json")), "aborted")
    if Path("exit.json").exists():
        raise SystemExit("Run ended. Use verify.py on the closed files.")
    owners = get("owners")
    for role, owner in owners.items():
        pid = owner["pid"]
        require(process(pid)["birth"] == owner["birth"], f"unexpected PID {role}")
    pulse = get("heartbeat")
    require(0 <= time.monotonic()-pulse["mono"] < 2, "stale heartbeat")
    previous = None
    boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    with open("samples.jsonl") as f:
        for seq in range(pulse["seq"]+1):
            row = json.loads(next(f))
            require(row["seq"] == seq and row["boot"] == boot, "missing sample or reboot")
            if previous:
                require(0 < row["mono"]-previous["mono"] <= 1.75, "gap")
            for key, proc in row["processes"].items():
                if key != "target-peer":
                    require(all(proc[k] == v for k,v in owners[key].items()), "process changed")
            check(row)
            previous = row
    from collections import Counter
    counts = Counter()
    if Path("requests.csv").exists():
        with open("requests.csv") as f:
            for _, role, *_ in csv.reader(f):
                counts[role] += 1
    print(json.dumps(dict(run=cfg["run"], heartbeat=pulse, responses=counts, **row["processes"]["worker"])))


if __name__ == "__main__":
    status(sys.argv[1])

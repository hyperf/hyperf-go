"""Inject evidence errors into private copies, retaining the entire source run."""
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile

from verify import analyze


def edit_sample(lines):
    del lines[1]


def remove_order(lines):
    del lines[0]


def duplicate(lines):
    lines.insert(0, lines[0])


def overspend(lines):
    row = json.loads(lines[0])
    row["processes"]["control"]["rss"] = 257*1024**2
    lines[0] = json.dumps(row)+"\n"


def too_late(lines):
    row = lines[0].split(",")
    row[4] = "101"
    lines[0] = ",".join(row)


def latency(lines):
    for i, line in enumerate(lines):
        row = line.split(",")
        if row[1] == "control":
            row[5] = "301"
            lines[i] = ",".join(row)


def run(source):
    if json.loads((source/"config.json").read_text())["kind"] != "smoke":
        raise ValueError("use a disposable smoke run")
    os.chdir(source)
    analyze()
    print("control OK")
    for name, transform, expected in [
        ("order.jsonl", remove_order, "order gap or duplicate"),
        ("order.jsonl", duplicate, "order gap or duplicate"),
        ("samples.jsonl", edit_sample, "missing sample"),
        ("samples.jsonl", overspend, "process limit"),
        ("requests.csv", too_late, "launch delay"),
        ("requests.csv", latency, "latency budget"),
    ]:
        with tempfile.TemporaryDirectory(dir=source.parent) as scratch:
            dest = Path(scratch)/"run"
            shutil.copytree(source, dest)
            os.chdir(dest)
            path = Path(name)
            lines = path.read_text().splitlines(keepends=True)
            transform(lines)
            path.write_text("".join(lines))
            try:
                analyze()
            except ValueError as err:
                if not str(err).startswith(expected):
                    raise
                print(f"{transform.__name__} rejected: {err}")
            else:
                raise RuntimeError(f"unnoticed mutation {transform.__name__}")
            finally:
                os.chdir(source)
    analyze()
    print("control OK")


if __name__ == "__main__":
    run(Path(sys.argv[1]).resolve())

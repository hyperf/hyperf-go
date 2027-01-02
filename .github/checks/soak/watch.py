"""Read-only v2/v3/v4 observer on a separate, UTC-synchronized host.

Start as soon as heartbeat.json is visible. A successful exit signals closure
only. Run verify.py independently on the finished evidence.
"""
import argparse
import json
import math
from pathlib import Path
import sys
import time


def check(ok, message):
    if not ok:
        raise ValueError(message)


class Watch:
    def __init__(self, directory, run):
        self.root = directory
        self.cfg = self.read("config")
        check(self.cfg["protocol"] in (2, 3, 4) and self.cfg["run"] == run, "unexpected protocol or run")
        self.previous = None
        self.position = None
        self.latest = 0

    def read(self, name):
        return json.loads((self.root / (name + ".json")).read_text())

    def traffic(self, now, ended):
        start = self.read("start")
        elapsed = now - start["utc"]
        seconds = self.cfg["seconds"]
        path = self.root / "requests.csv"
        if elapsed < 0 and not ended and not path.exists():
            return
        # On late attachment only inspect the tail. Afterwards check every
        # newly settled row. Rows may finish out of launch order.
        with path.open("rb") as f:
            size = f.seek(0, 2)
            if self.position is None:
                if size > 65536:
                    f.seek(size - 65536)
                    f.readline(1024)
                else:
                    f.seek(0)
                self.position = f.tell()
            check(self.position <= size, "requests truncated")
            f.seek(self.position)
            while line := f.readline(1024):
                if not line.endswith(b"\n"):
                    check(not ended and len(line) < 1024, "incomplete request")
                    break
                _, _, _, offset, late, _, _, _ = line.split(b",")
                offset = float(offset)
                check(0 <= float(late) <= 100 and 0 <= offset < seconds and offset <= elapsed + .5,
                      "launch delay or invalid offset")
                self.latest = max(self.latest, offset)
                self.position = f.tell()
        if ended:
            end = self.read("end")
            check(end["mono"] - start["mono"] >= seconds and self.latest >= seconds - 1, "early end")
            if (self.root / "drained.json").exists():
                drained = self.read("drained")["mono"]
                check(end["mono"] <= drained <= start["mono"] + seconds + 5, "drain budget")
            else:
                check(elapsed < seconds + 6, "drain stalled")
        else:
            check(elapsed - self.latest < 5, "dispatch stalled")

    def poll(self, now):
        def exists(name):
            return (self.root / name).exists()

        check(not any(exists(f) for f in ("STOP", "failure.txt", "first-error.json")), "aborted")
        check(self.read("config") == self.cfg, "configuration changed")
        pulse = self.read("heartbeat")
        seq, mono, utc = (pulse[k] for k in ("seq", "mono", "utc"))
        check(type(seq) is int and seq >= 0 and 0 <= mono < math.inf and math.isfinite(utc), "bad heartbeat")
        if self.previous and pulse != self.previous:
            gap = mono - self.previous["mono"]
            delta = utc - self.previous["utc"]
            check(seq == self.previous["seq"] + 1 and 0 < gap <= 1.75 and
                  delta > 0 and abs(delta - gap) <= .5, "heartbeat discontinuity")
        self.previous = pulse
        complete = exists("complete.json")
        closing = exists("stop-monitor")
        ended = exists("end.json")
        if exists("start.json"):
            self.traffic(now, ended)
        else:
            check(seq < 20 and not ended, "dispatch never started")
        if closing:
            check(ended and exists("drained.json"), "early shutdown")
        closed = exists("exit.json")
        if closed:
            exits = self.read("exit")
            roles = {"order", "task", "worker", "control", "control-peer", "target", "target-peer", "monitor"}
            if self.cfg["kind"] in ("pilot", "long"):
                roles.add("ttl")
            check(closing and exits == dict.fromkeys(roles, 0), "unclean exit")
        check(-.5 <= now - utc < (75 if closing else 2), "stale or future heartbeat")
        if complete:
            mark = self.read("complete")
            check(closing and closed and utc <= mark["utc"] <= now + .5 and
                  all(mark[k] == self.cfg[k] for k in ("source", "binaries")), "invalid completion")
        return complete


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("run", help="expected SOAK_RUN")
    args = parser.parse_args()
    observer = Watch(args.directory, args.run)
    while not observer.poll(time.time()):
        time.sleep(.2)
    print(args.run, "closed; verify the evidence separately")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, TypeError, KeyError) as error:
        sys.exit(f"watch: {error}")

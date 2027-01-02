"""One independent sampler, one monotonic epoch, no resume across gaps."""
import http.client
import json
import os
from pathlib import Path
import shutil
import sys
import time

PORT = dict(order=18781, task=18782, worker=18783, control=18784, target=18785)
PORT.update({"control-peer": 18786, "target-peer": 18787})
MIB = 1024**2
CLOCK = os.sysconf("SC_CLK_TCK")
CG = Path("/sys/fs/cgroup")


class ProbeConnection(http.client.HTTPConnection):
    def __init__(self, role, timeout, stopped):
        super().__init__("127.0.0.1", PORT[role], timeout=timeout)
        self.stopped = stopped

    def send(self, data):
        if self.sock is None:
            self.connect()
        if self.stopped is not None and self.stopped.is_set():
            raise RuntimeError("stop probe")
        super().send(data)


def request(role, path="/metrics", method="GET", timeout=1, stopped=None):
    conn = ProbeConnection(role, timeout, stopped)
    try:
        conn.request(method, path)
        response = conn.getresponse()
        return response.status, response.read().decode()
    finally:
        conn.close()


def metrics(role):
    status, raw = request(role)
    if status != 200:
        raise RuntimeError((role, status, raw))
    return json.loads(raw)


def atomic(name, data):
    path = Path(name)
    temp = path.with_suffix(".new")
    temp.write_text(json.dumps(data))
    temp.replace(path)


def process(pid):
    proc = Path("/proc") / str(pid)
    fields = (proc / "stat").read_text().rsplit(")", 1)[1].split()
    if fields[0] == "Z":
        raise RuntimeError(f"dead pid {pid}")
    return dict(pid=pid, birth=int(fields[19]), rss=int(fields[21])*os.sysconf("SC_PAGE_SIZE"),
                fd=len(list((proc/"fd").iterdir())), cpu_s=(int(fields[11])+int(fields[12]))/CLOCK)


def check(row):
    if row["free"] < 5*1024*MIB or row["working"] > 12*1024*MIB:
        raise ValueError("host limit")
    for role, stats in row["processes"].items():
        cap = {"mysql": 2500, "redis": 3072, "load": 512}.get(role, 256)
        if stats["rss"] > cap*MIB or stats["fd"] > 1024 or stats.get("goroutines", 0) > 256:
            raise ValueError(f"process limit {role}")
        if stats.get("dropped", 0) or stats.get("dead", 0) or stats.get("overdue_ms", 0) > 5000:
            raise ValueError(f"loss, dead letter or backlog {role}")
        if stats.get("pending", 0) > 64 or stats.get("lag", 0) > 64:
            raise ValueError(f"pending limit {role}")


def sample_metrics(role, stats):
    # The timestamp at the beginning of a sample cannot date the final
    # HTTP response in a serial scrape. Bracket every service individually.
    stats["scrape_start_ns"] = time.monotonic_ns()
    info = metrics(role)
    stats["scrape_end_ns"] = time.monotonic_ns()
    if info.get("pid", stats["pid"]) != stats["pid"]:
        raise RuntimeError("listener identity mismatch")
    stats.update(info)


def sample():
    start, wall = time.monotonic(), time.time()
    seq, last = 0, start
    boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    with open("samples.jsonl", "x", buffering=1) as out:
        while not Path("stop-monitor").exists():
            now = time.monotonic()
            ts = time.time()
            if now-last > 1.75 or abs((ts-wall)-(now-start)) > 0.5 or now-start-seq > 0.75:
                raise RuntimeError("clock or sampling gap")
            pages = dict(line.split() for line in (CG/"memory.stat").read_text().splitlines())
            row = dict(seq=seq, utc=ts, mono=now, boot=boot, free=shutil.disk_usage(".").free,
                       working=int((CG/"memory.current").read_text())-int(pages["inactive_file"]),
                       steal_ticks=int(Path("/proc/stat").read_text().splitlines()[0].split()[8]),
                       cpu={k:int(v) for k,v in (line.split() for line in (CG/"cpu.stat").read_text().splitlines())},
                       processes={})
            for role, owner in json.loads(Path("owners.json").read_text()).items():
                try:
                    stats = process(owner["pid"])
                    if stats["birth"] != owner["birth"]:
                        raise RuntimeError(f"pid reuse {role}")
                    if role in PORT:
                        sample_metrics(role, stats)
                    row["processes"][role] = stats
                except (OSError, http.client.HTTPException, RuntimeError):
                    # A rolling change must have been announced before the PID exits.
                    if role != "target-peer":
                        raise
                    current = json.loads(Path("owners.json").read_text())[role]
                    if current != owner:
                        stats = process(current["pid"])
                        if stats["birth"] != current["birth"]:
                            raise RuntimeError("new peer identity mismatch")
                        sample_metrics(role, stats)
                        row["processes"][role] = stats
                    elif Path("rolling").exists():
                        row["rolling"] = True
                    else:
                        raise
            row["sample_end_ns"] = time.monotonic_ns()
            out.write(json.dumps(row, separators=(",", ":"))+"\n")
            check(row)
            if seq % 10 == 0:
                os.fsync(out.fileno())
            atomic("heartbeat.json", dict(seq=seq, mono=now, utc=ts))
            last = now
            seq += 1
            time.sleep(max(0, start+seq-time.monotonic()))


if __name__ == "__main__":
    try:
        sample()
    except BaseException as exc:
        Path("STOP").write_text(str(exc))
        raise

"""Read-only offline verifier. Reconstruct IDs from rates, never from observed totals."""
import csv
import json
import math
from collections import Counter, defaultdict
from pathlib import Path
import sys

from faults import require
from monitor import PORT, check
from workload import GROUPS, MAX_LATE_MS, schedule, validate


def get(name):
    return json.loads(Path(name+".json").read_text())


def records(name):
    with open(name+".jsonl") as source:
        yield from map(json.loads, source)


def continuity(start, end, rows, timed=False):
    maximum = 0
    rotations = []
    first = last = None
    owners, peaks, before, after = {}, {}, {}, {}
    for seq, row in enumerate(rows):
        require(row["seq"] == seq, "missing sample")
        check(row)
        if last:
            if timed:
                require(last["sample_end_ns"] <= round(row["mono"]*1e9), "overlapping samples")
            gap = row["mono"]-last["mono"]
            maximum = max(maximum, gap)
            require(0 < gap <= 1.75 and last["boot"] == row["boot"], "sample gap")
            require(abs(row["utc"]-first["utc"]-(row["mono"]-first["mono"])) <= .5, "clock step")
        else:
            first = row
        required = set(PORT) | {"load", "mysql", "redis"}
        if row.get("rolling"):
            required.remove("target-peer")
        require(set(row["processes"]) == required, "missing process sample")
        if timed:
            require(row["sample_end_ns"] >= round(row["mono"]*1e9), "invalid sample interval")
        for role, info in row["processes"].items():
            if timed and role in PORT:
                require(round(row["mono"]*1e9) <= info["scrape_start_ns"] <= info["scrape_end_ns"]
                        <= row["sample_end_ns"], "invalid service interval")
            identity = info["pid"], info["birth"]
            if role == "target-peer":
                if not rotations or rotations[-1]["identity"] != identity:
                    rotations.append(dict(identity=identity, utc=row["utc"]))
            else:
                require(owners.setdefault(role, identity) == identity, f"restart {role}")
            peaks[role] = {key: max(peaks.get(role, {}).get(key, 0), value) for key, value in info.items()
                           if key in ("rss", "heap", "goroutines", "fd", "db_open", "pending", "lag", "overdue_ms")}
        if row["mono"] <= start and (not timed or row["sample_end_ns"] <= round(start*1e9)):
            before = row["processes"]
        after = row["processes"]
        last = row
    require(first and first["mono"] <= start-8 and last["mono"] >= end+8, "sample coverage")
    for name in ("control", "control-peer", "target", "task", "order", "worker"):
        for key, limit in [("rss", 32*1024**2), ("goroutines", 12), ("fd", 16)]:
            require(after[name][key]-before[name][key] <= limit, f"residual {name}.{key}")
    return dict(rotations=rotations, samples=last["seq"]+1, max_gap_s=maximum, peaks=peaks, idle=before, final=after)


def validate_orders(n, rows):
    for key in range(1, n+1):
        r = next(rows, {})
        require(r.get("ID") == key, "order gap or duplicate")
        amount = key%97+1
        expected = dict(Tenant=7, Balance=100-amount, Version=2, Enabled=0, LedgerTenant=7,
                        NoticeTenant=7, NoticeGeneration=0, Amount=amount, NoticeAmount=amount,
                        Generation=0, Sends=1, FailedAttempts=0, AttemptGeneration=0,
                        State="done", Job=str(key))
        require(all(r.get(k) == v for k,v in expected.items()), "wrong business fields")
        require(json.loads(r["Envelope"]) == envelope(key), "wrong envelope")
    tickets = set()
    last = None
    for _ in range(n):
        r = next(rows, {})
        require("ticket" in r, "missing or duplicate effect")
        key = int(r["message"]["id"])
        require(1 <= key <= n and key not in tickets and r["message"] == envelope(key), "wrong ticket")
        stamp = tuple(map(int, r["ticket"].split("-")))
        require(last is None or stamp > last, "repeated stream ID")
        last = stamp
        tickets.add(key)
    group = next(rows, {})
    require(group.get("Name") == "notify" and group["Pending"] == group["Lag"] == 0 and
            group["EntriesRead"] == n and group["LastDeliveredID"] == r["ticket"], "missing ACK")
    summary = next(rows, {})
    require(summary.get("differences") == summary.get("pending") == 0 and
            all(summary.get(k) == n for k in ("orders", "ledger", "notices", "hf_jobs", "attempts", "acked"))
            and next(rows, None) is None, "unexpected totals")
    return summary


def envelope(key):
    return dict(id=str(key), name="refund.notify", payload=dict(Order=key, Tenant=7, Amount=1+key%97))


def validate_tasks(n, rows, exclusive):
    for key in range(1, n+1):
        r = next(rows, {})
        require(r.get("id") == str(key) and r["cached"] == r["value"] == f"tea-{key}" and
                r["attempts"] == "1" and r["generation"] == "0" and r["state"] == "done", "task mismatch")
        body = json.loads(r["body"])
        require(body["id"] == str(key) and body["name"] == "hf.trace.v1.jobs" and
                body["payload"]["body"] == r["value"], "task content")
        written = r["job_expire_ms"]-86400000
        require(r["before_ms"] <= written <= r["seen_ms"], "job TTL")
        if exclusive:
            require(r["before_ms"] <= r["result_expire_ms"]-172800000 <= written, "result TTL")
        else:
            require(r["result_expire_ms"] == -1, "legacy TTL")
    require(next(rows, None) is None, "extra task")


def verify_faults(want):
    trace = defaultdict(list)
    if Path("faults.jsonl").exists():
        for item in records("faults"):
            trace[item["second"]].append(item)
    require(set(trace) == set(want), "fault coverage")
    arrivals, statuses = Counter(), {}
    durations = defaultdict(list)
    for sec, mode in want.items():
        rows = trace[sec]
        require(rows[0]["event"] == "start" and rows[-1]["event"] == "recovered" and
                all(row["mode"] == mode for row in rows), "fault ordering")
        require(0 < rows[-1]["elapsed"] <= 2, "recovery budget")
        durations[mode].append(rows[-1]["elapsed"])
        expected = {"fail": [("peer", 2), ("open", 0), ("empty", 0), ("open", 0), ("ok", 1), ("ok", 1)],
                    "slow": [("deadline", 1), ("open", 0), ("empty", 0), ("open", 0), ("ok", 1), ("ok", 1)],
                    "empty": [("empty", 0), ("ok", 1)],
                    "drain": [("peer", 2), ("ok", 1), ("ok", 1)]}[mode]
        calls = [r for r in rows if "id" in r]
        require(len(calls) == len(expected), "fault call count")
        if mode == "drain":
            restarts = [r for r in rows if r.get("event") == "restart"]
            require(len(restarts) == 1 and restarts[0]["old"]["pid"] != restarts[0]["new"]["pid"], "roll")
        for call, (outcome, hits) in zip(calls, expected):
            k = call["id"]
            code = {"ok": 200, "deadline": 504}.get(outcome, 503)
            require(k not in statuses and call["status"] == code and
                    call["body"] == (str(k) if outcome == "ok" else outcome), "fault response")
            statuses[k] = code
            arrivals[k] = hits
    return durations, arrivals, statuses


def check_peers(role, n, arrivals, statuses):
    for name, probes in [(role, statuses.copy()), (role+"-peer", arrivals.copy())]:
        peer = name != role
        seen = bytearray(n+1)
        with open(name+".log") as f:
            for line in f:
                fields = list(map(int, line.split()))
                k = fields[0]
                if k > n:
                    if peer:
                        require(probes.get(k, 0) > 0, "unexpected probe receipt")
                        probes[k] -= 1
                    else:
                        require(probes.pop(k, None) == fields[1], "probe status")
                else:
                    require(k > 0 and not seen[k], "unexpected or repeated receipt")
                    seen[k] = 1
                    if peer:
                        require(k%100 != 0, "unsent request reached peer")
                    else:
                        require(fields[1] == (422 if k%100 == 0 else 200), "wrong observed status")
        require(not any(probes.values()) and sum(seen) == n-(n//100 if peer else 0), "missing receipt")


def checked_requests(rows):
    """Replay the driver's per-role batches in recorded settlement order."""
    pending = {role: [] for role in GROUPS}
    for row in rows:
        # Let the caller validate the row before adding it to a batch.
        yield row
        role = row[1]
        batch = pending[role]
        batch.append(float(row[5]))
        if len(batch) == 100:
            validate(role, batch)
            batch.clear()
    for role, batch in pending.items():
        if batch:
            validate(role, batch)


def analyze():
    cfg, start, end = get("config"), get("start"), get("end")
    kind, seconds = cfg["kind"], cfg["seconds"]
    require(not Path("failure.txt").exists() and not Path("STOP").exists(), "aborted")
    require(set(get("exit")) == set(PORT)|{"monitor"}|({"ttl"} if kind in ("pilot","long") else set()) and all(v==0 for v in get("exit").values()), "exit")
    require(not Path("first-error.json").exists(), "recorded load failure")
    require(cfg.get("protocol") in (None, 2, 3, 4), "unexpected protocol")
    if cfg.get("protocol") in (2, 3, 4):
        complete = get("complete")
        require(complete["binaries"] == cfg["binaries"] and complete["source"] == cfg["source"],
                "fingerprint changed")
    if cfg.get("protocol") == 4:
        require("launch.so" in cfg["binaries"] and "launch.c" in cfg["source"], "missing native launcher")
    duration = end["mono"]-start["mono"]
    require(duration >= seconds and abs(duration-(end["utc"]-start["utc"])) <= .5, "duration")
    drained = get("drained")["mono"]
    # Count pending clients and final validation against the same deadline.
    drainage = drained - (start["mono"] + seconds)
    require(end["mono"] <= drained and 0 <= drainage <= 5, "drain budget")
    report = continuity(start["mono"], end["mono"], records("samples"), cfg.get("protocol") in (3, 4))
    if kind in ("pilot","long"):
        from retention import check_ttl
        require(cfg["exclusive"] and seconds >= (1800 if kind == "pilot" else 96*3600), "not a complete observation")
        report["ttl"] = check_ttl(records("ttl"), kind == "pilot")
    plan, faults = Counter(), {}
    for second, mode, launch in schedule(kind, seconds):
        if mode:
            faults[second] = mode
        for _, _, role, _ in launch:
            plan[role] += 1
    require(plan == end["counts"], "scheduled count")
    delays = defaultdict(list)
    observed = {role: bytearray(n+1) for role,n in plan.items()}
    late_max, business = 0, 0
    # Reconstruct planned offsets and phases; do not trust labels from the driver.
    from workload import step
    previous = Counter()
    second = -1
    with open("requests.csv") as source:
        for phase, role, ident, offset, late, latency, status, body in checked_requests(csv.reader(source)):
            key, offset, late, latency = int(ident), float(offset), float(late), float(latency)
            require(all(map(math.isfinite, (offset,late,latency))), "nonfinite time")
            # Completion order can differ from launch order.
            if int(offset) > second:
                while second < int(offset):
                    if second >= 0:
                        previous.update(dict(zip(GROUPS, step(kind, second)[1])))
                    second += 1
            stage, rates = step(kind, int(offset))
            index = GROUPS.index(role)
            base = previous[role]-sum(step(kind,s)[1][index] for s in range(int(offset), second))
            require(0 <= offset < seconds and phase == stage and 1 <= key-base <= rates[index], "wrong plan")
            due = int(offset)+(key-base-1+index/8)/rates[index]
            require(abs(offset-due) < 1e-6 and 0 <= late <= MAX_LATE_MS and late <= latency, "launch delay")
            require(0 < key <= plan[role] and not observed[role][key], "duplicate launch")
            observed[role][key] = 1
            rejected = role in ("target", "control") and key%100 == 0
            business += rejected
            require(int(status) == (422 if rejected else 200) and ident == body, "unexpected response")
            late_max = max(late_max, late)
            delays[(int(offset//3600), phase, role)].append(latency)
    require(all(sum(observed[k]) == n for k,n in plan.items()), "missing launch")
    buckets = {}
    for (hour, phase, role), values in delays.items():
        row = validate(role, values)
        row["cumulative_ms"] = {str(limit): sum(t <= limit for t in values) for limit in (1,5,10,25,50,100,200,500,1000)}
        buckets[f"{hour}/{phase}/{role}"] = row
    recovery, arrivals, statuses = verify_faults(faults)
    restarts = [r for r in records("faults") if r.get("event") == "restart"] if faults else []
    instances = report["rotations"]
    require(len(instances) == len(restarts)+1, "unplanned restart")
    for i, event in enumerate(restarts):
        require(event["old"]["pid"] == instances[i]["identity"][0] and
                event["new"]["pid"] == instances[i+1]["identity"][0] and
                abs(instances[i+1]["utc"]-event["utc"]) <= 2, "restart evidence")
    check_peers("control", plan["control"], {}, {})
    check_peers("target", plan["target"], arrivals, statuses)
    require(report["final"]["target"]["alerts"] == sum(v>=500 for v in statuses.values()) and
            report["final"]["control"]["alerts"] == 0, "alert total")
    summary = validate_orders(plan["order"], records("order"))
    validate_tasks(plan["task"], records("tasks"), cfg.get("exclusive", False))
    report.update(kind=kind, seconds=duration, planned=plan, business422=business, max_late_ms=late_max,
                  drain_s=drainage, latency=buckets, recovery_s=recovery, orders=summary,
                  checked_tasks=plan["task"], probes=len(statuses), peer_probes=sum(arrivals.values()))
    return report


if __name__ == "__main__":
    import os
    os.chdir(sys.argv[1])
    print(json.dumps(analyze(), indent=2))

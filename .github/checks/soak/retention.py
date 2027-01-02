"""Recheck Redis observations using server times including the two expiry boundaries."""
import json

from faults import require


def check_ttl(observations, preview=False):
    ids = ("same", "changed")
    phases = {name: [] for name in ids}
    last = {}
    edges = {}
    initial = {}
    retired = None
    for row in observations:
        require(retired is None, "observation after retirement")
        phase = row["event"]
        if phase == "retired":
            retired = row["stream"]
            continue
        data = row["observation"]
        key = data["id"]
        current = data["seen_ms"]
        require(key in ids and row["round"] in (1, 2, 3), "unknown TTL series")
        if key in last:
            require(0 <= current-last[key] <= 15000, "TTL sampling gap")
        last[key] = current
        if phase == "insert":
            require(row["exclusive"], "persistent legacy mode")
            require(not phases[key] or phases[key][-1] == (row["round"]-1, "expired"), "repeat TTL insert")
            if key in edges:
                require(data["before_ms"] >= edges[key]["result_expire_ms"], "premature reuse")
            require(0 <= current-data["before_ms"] <= 4000, "insert timing")
            initial.setdefault(key, current)

            written = data["result_expire_ms"]-172800000
            success = data["job_expire_ms"]-86400000
            require(data["before_ms"] <= written <= success <= current, "default TTL")
            require(data["value"] == ("mint" if key == "changed" and row["round"] == 2 else "tea"), "reuse")
            body = json.loads(data["body"])
            require(body["name"] == "hf.trace.v1.jobs" and body["id"] == key
                    and body.get("generation", 0) == 0 and body["payload"]["body"] == data["value"],
                    "TTL message mismatch")
            edges[key] = data
        require(key in edges, "missing TTL insertion")
        if phase in ("both", "insert"):
            require(data["job_expire_ms"] == edges[key]["job_expire_ms"] >= current and
                    data["state"] == "done" and data["attempts"] == "1" and data["generation"] == "0"
                    and data["body"] == edges[key]["body"], "done state")
        else:
            require(data["job_expire_ms"] == -2 and current >= edges[key]["job_expire_ms"]
                    and all(data[k] == "" for k in ("body", "generation", "attempts", "state")), "early job loss")
        if phase == "expired":
            require(data["result_expire_ms"] == -2 and current >= edges[key]["result_expire_ms"]
                    and not data["value"], "early result loss")
        else:
            require(data["result_expire_ms"] == edges[key]["result_expire_ms"] >= current and
                    data["value"] == edges[key]["value"], "missing or refreshed result")
        label = (row["round"], phase)
        if not phases[key] or phases[key][-1] != label:
            if phase in ("both", "result-only"):
                value = data["value"]
                require(row.get("publish") == {value: "ok", value+"-conflict": "conflict"}, "TTL publish evidence")
                after = row.get("after", {})
                require(0 <= after.get("seen_ms", -1)-current <= 15000 and
                        after == dict(data, seen_ms=after["seen_ms"]), "TTL retry changed records")
            elif phase == "expired":
                require(row.get("lookup") == "not_found", "missing expiry lookup")
            phases[key].append(label)
    want = [(i, p) for i in (1, 2) for p in ("insert", "both", "result-only", "expired")]+[(3, "insert")]
    if preview:  # This verifies retention while both records exist, never expiry.
        want = [(1, "insert"), (1, "both")]
    require(all(phases[k] == want for k in ids), "incomplete TTL cycles")
    require(abs(initial["same"]-initial["changed"]) <= 15000, "nonconcurrent TTL series")
    minimum = 1800000 if preview else 96*3600000
    require(all(last[k]-initial[k] >= minimum for k in ids), "incomplete elapsed time")
    require(retired and retired["entries_added"] == (2 if preview else 6)
            and all(retired[k] == 0 for k in ("consumers", "pending", "lag", "xlen", "due", "dead")),
            "incomplete TTL worker retirement")
    return phases

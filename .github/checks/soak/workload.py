"""The launch plan is a function of elapsed seconds, independent of responses."""
from math import ceil

LIMITS = {"control": (100, 250), "target": (100, 250), "order": (150, 300), "task": (200, 500)}
MAX_LATE_MS = 100
FAULTS = ("fail", "slow", "empty", "drain")
GROUPS = tuple(LIMITS)


def fault_at(kind, second):
    if kind == "smoke":
        return FAULTS[(second-5)//6] if 5 <= second < 29 and (second-5)%6 == 0 else None
    if kind == "pilot":
        if second >= 60 and (second-60)%150 == 0 and second < 60+12*150:
            return FAULTS[(second-60)//150%4]
    if kind == "long" and 0 <= second//28800 < 12 and second % 28800 == 3600:
        return FAULTS[second//28800%4]


def step(kind, second):
    if kind == "steps":
        rates = (5, 10, 15, 20)[second//15]
        return f"step{rates}", (rates, rates, max(1, rates//10), max(1, rates//10))
    if any(fault_at(kind, second-i) for i in range(4)):
        # Dedicated probes own the treatment lane. Other lanes continue as scheduled.
        return "fault", (10, 0, 1, 1)
    if kind == "pilot" and second%300 >= 270 or kind == "long" and second%21600 >= 21000:
        return "peak", (16, 16, 2, 2)
    return "steady", (10, 10, 1, 1)


def schedule(kind, seconds):
    ids = dict.fromkeys(GROUPS, 0)
    for sec in range(seconds):
        phase, rates = step(kind, sec)
        launch = []
        for i, (role, count) in enumerate(zip(GROUPS, rates)):
            for n in range(count):
                ids[role] += 1
                launch.append((sec+(n+i/8)/count, phase, role, ids[role]))
        yield sec, fault_at(kind, sec), sorted(launch)


def percentile(values, p):
    return sorted(values)[ceil(len(values)*p/100)-1]


def validate(role, times):
    p95, p99 = (percentile(times, p) for p in (95, 99))
    if p95 > LIMITS[role][0] or p99 > LIMITS[role][1]:
        raise ValueError(f"latency budget {role}: {p95}, {p99}")
    return {"count": len(times), "p95_ms": p95, "p99_ms": p99, "max_ms": max(times)}

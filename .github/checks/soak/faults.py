"""Bounded probes on the treatment pair only. All calls are individually logged."""
from concurrent.futures import ThreadPoolExecutor
import json
import time

from monitor import metrics, request


def require(ok, detail):
    if not ok:
        raise ValueError(detail)


def wait_until(fn, budget):
    end = time.monotonic()+budget
    while time.monotonic() < end:
        if fn():
            return
        time.sleep(.005)
    raise TimeoutError(fn)


def inject(second, mode, rotate, cancelled):
    with open("faults.jsonl", "a", buffering=1) as out:
        start = time.monotonic()
        base = 900000000 + second*10
        before = metrics("target")
        index = 0

        def log(**data):
            print(json.dumps(dict(second=second, mode=mode, utc=time.time(), **data)), file=out)

        def send(action="", want=200, text=None, hits=1):
            nonlocal index
            require(not cancelled.is_set(), "stop probe")
            index += 1
            key = base+index
            status, body = request("target", f"/q999/x?id={key}&mode={action}", stopped=cancelled)
            log(id=key, action=action, status=status, body=body, hits=hits)
            require((status, body) == (want, text or str(key)), (mode, action, status, body))

        log(event="start")
        errors = 0
        peer = "target-peer"
        if mode in ("fail", "slow"):
            if mode == "fail":
                send(mode, 503, "peer", 2)
            else:
                send(mode, 504, "deadline")
            send("", 503, "open", 0)
            time.sleep(.30)
            send("empty", 503, "empty", 0)
            with ThreadPoolExecutor(1) as pool:
                probe = pool.submit(send, "hold")
                wait_until(lambda: metrics(peer)["active"] == 1, .1)
                send("", 503, "open", 0)
                probe.result()
            errors = 4
        elif mode == "empty":
            send(mode, 503, "empty", 0)
            errors = 1
        elif mode == "drain":
            with ThreadPoolExecutor(1) as pool:
                admitted = pool.submit(send, "hold")
                wait_until(lambda: metrics(peer)["active"] == 1, .1)
                require(not cancelled.is_set(), "stop drain")
                require(request(peer, "/drain", "POST", stopped=cancelled)[0] == 202, "not in flight")
                send("", 503, "peer", 2)
                admitted.result()
            require(not cancelled.is_set(), "stop drain")
            require(request(peer, "/drain", "POST", stopped=cancelled)[0] == 200, "incomplete drain")
            previous = metrics(peer)
            require(not cancelled.is_set(), "stop restart")
            rotate()
            current = metrics(peer)
            require(previous["pid"] != current["pid"], "old PID")
            log(event="restart", old=previous, new=current)
            time.sleep(.30)
            errors = 1
        else:
            raise ValueError(mode)
        send()
        after = metrics("target")
        require(after["alerts"]-before["alerts"] == errors, "alert delta")
        elapsed = time.monotonic()-start
        log(event="recovered", elapsed=elapsed, alerts=errors)
        require(elapsed <= 2, "recovery budget")

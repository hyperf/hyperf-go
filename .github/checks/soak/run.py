"""Launch isolated services and open-loop traffic. A completed run is not a release gate."""
import argparse
import concurrent.futures as futures
import csv
import fcntl
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import time
from contextlib import ExitStack, contextmanager

from faults import inject, require, wait_until
from monitor import PORT, atomic, metrics, process
from timing import StopSignal, compete, configure, prepare, read_reply
from workload import MAX_LATE_MS, GROUPS, schedule, step, validate

HERE = Path(__file__).resolve().parent
PROCESSES = {}
OWNERS = {}
COMMAND = {"order": ["order", "server"], "task": ["tasks", "server"], "worker": ["order", "worker"]}
for role in ("control-peer", "target-peer", "control", "target"):
    COMMAND[role] = ["rpc", role]


def digest(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def owner(role, pid):
    stat = process(pid)
    OWNERS[role] = dict(pid=pid, birth=stat["birth"])
    atomic("owners.json", OWNERS)


def start(role):
    binary, *args = COMMAND[role]
    command = [BIN/binary, *args]
    if binary == "rpc" and RPC_CPUS:
        cpu = RPC_CPUS[int(role.startswith("target"))]
        command = ["taskset", "-c", str(cpu), *command]
    with open(role+".log", "ab") as out, open("stderr.log", "ab") as err:
        child = subprocess.Popen(command, stdout=out, stderr=err)
    PROCESSES[role] = child

    def ready():
        require(child.poll() is None, f"{role} exited")
        try:
            return metrics(role).get("pid", child.pid) == child.pid
        except (OSError, RuntimeError):
            return False
    wait_until(ready, 5)
    owner(role, child.pid)


def stop(role):
    child = PROCESSES[role]
    if child.poll() is None:
        child.terminate()
        try:
            child.wait(7)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()
            raise
    require(child.returncode == 0, (role, child.returncode))


def rotate():
    name = "target-peer"
    Path("rolling").touch(exist_ok=False)
    stop(name)
    start(name)
    Path("rolling").unlink()


def guard():
    if "ttl" in PROCESSES:
        code = PROCESSES["ttl"].poll()
        if code is None:
            require(time.time()-Path("ttl.jsonl").stat().st_mtime <= 16, "TTL stalled")
        else:
            require(code == 0 and time.monotonic()-TTL_START >= TTL_MIN, "early TTL exit")
    if Path("STOP").exists():
        raise RuntimeError(Path("STOP").read_text())
    require(PROCESSES["monitor"].poll() is None, "monitor exited")
    heartbeat = json.loads(Path("heartbeat.json").read_text())
    require(time.monotonic()-heartbeat["mono"] < 2, "heartbeat missing")


# Prepare the next quarter-second in advance. A sleeping worker never owns
# a connection, and checks the shared stop event immediately before launch.
@contextmanager
def gate(cancelled):
    try:
        yield
    except BaseException as exc:
        cancelled.fail(exc)
        raise


def wait_for_slot(planned, cancelled):
    remaining = planned-time.monotonic()
    if remaining > 0:
        time.sleep(remaining)
    if cancelled.is_set():
        raise RuntimeError("pressure stopped")


def probe_at(planned, cancelled, second, mode):
    wait_for_slot(planned, cancelled)
    require(time.monotonic()-planned <= MAX_LATE_MS/1000, "late fault")
    inject(second, mode, rotate, cancelled)


def request_path(role, key):
    business = role in ("control", "target") and key%100 == 0
    path = "/q999/x" if role in ("control", "target") else "/"+role
    path = f"{path}?id={key}"+("&mode=business" if business else "")
    return path


def read_sample(slot, sock, offset, phase, role, key):
    status, body = read_reply(slot, sock)
    late = (slot["written_ns"]-slot["planned_ns"])/1e6
    latency = (slot["read_ns"]-slot["planned_ns"])/1e6
    return phase, role, key, round(offset, 6), late, latency, status, body


def dispatch(timers, cancelled, start, row):
    # Virtual CPUs may wake late. Race timers, never HTTP requests. One
    # irreversible claim per slot also covers connection errors and timeouts.
    planned = start+row[0]
    result = futures.Future()
    result.set_running_or_notify_cancel()
    prepared = prepare(row[2], request_path(*row[2:]))

    slot = dict(role=row[2], key=row[3], planned_ns=round(planned*1e9),
                queued_ns=time.monotonic_ns(), delivery="unsent", timers=[])
    cancelled.recent.append(slot)
    cancelled.outstanding[result] = slot

    def wake(cpu):
        try:
            sock = compete(slot, cancelled, cpu, prepared)
            if sock is None:
                return
            with sock:
                sample = read_sample(slot, sock, *row)
            expected = 422 if sample[1] in ("control", "target") and sample[2]%100 == 0 else 200
            if sample[-2:] != (expected, str(sample[2])):
                cancelled.fail(ValueError(sample), slot)
            result.set_result(sample)
        except BaseException as exc:
            slot["error"] = repr(exc)
            cancelled.fail(exc, slot)
            result.set_exception(exc)

    def check_worker(job):
        # A broken executor (e.g. rejected CPU affinity) can fail before
        # invoking wake. Stop the run instead of silently losing a timer.
        if job.cancelled() or job.exception() is not None:
            cancelled.fail(job.exception() if not job.cancelled() else futures.CancelledError(), slot)

    for cpu, timer in timers.items():
        timer.submit(wake, cpu).add_done_callback(check_worker)
    return result


def timer_pools(stack):
    cpus = sorted(os.sched_getaffinity(0))[:4]
    return {cpu: stack.enter_context(futures.ThreadPoolExecutor(
        12, initializer=os.sched_setaffinity, initargs=(0, {cpu}))) for cpu in cpus}


@contextmanager
def save_inflight(queue, cancelled):
    # Thread pools join before this handler. Keep responses that completed
    # during cancellation separate from the last successfully settled batch.
    try:
        yield
        # Now that all pools have joined, include any late failure from a
        # losing timer or an admin callback before permitting end.json.
        if cancelled.cause is not None:
            raise cancelled.cause
        require(not cancelled.is_set(), "pressure stopped")
        cancelled.set()
    except BaseException as exc:
        cancelled.fail(exc)
        try:
            cancelled.dump()
            with open("inflight.csv", "x") as out:
                writer = csv.writer(out)
                for future in queue:
                    if future.done() and not future.cancelled() and future.exception() is None:
                        writer.writerow(future.result())
        except OSError as err:
            exc.add_note(f"inflight evidence: {err}")
        if cancelled.cause is not None and cancelled.cause is not exc:
            raise cancelled.cause from exc
        raise


def submit_admin(pool, stop, fn, *args, **kwargs):
    def completed(job):
        if job.cancelled():
            stop.fail(futures.CancelledError())
        elif job.exception() is not None:
            stop.fail(job.exception())

    job = pool.submit(fn, *args, **kwargs)
    job.add_done_callback(completed)
    return job


def run_load(kind, seconds):
    # Keep submission order within a poll. A set can move two ready
    # replies across a 100-sample boundary based on their object hashes.
    # Never wait for an earlier request that is still in flight.
    queue = []
    counts = dict.fromkeys(GROUPS, 0)
    buckets = {role: [] for role in GROUPS}
    stages = {}
    if kind == "steps":
        for sec in range(0, seconds, 15):
            phase, rates = step(kind, sec)
            stages[phase] = {role: [15*rate, []] for role,rate in zip(GROUPS, rates)}
    order_from = 1
    checking = fault = None
    cancelled = StopSignal()
    start_time = time.monotonic()+.5
    drain_deadline = start_time + seconds + 5
    atomic("start.json", dict(mono=start_time, utc=time.time()+start_time-time.monotonic()))
    with open("requests.csv", "x", buffering=1) as out, open("online.log", "x") as online, \
            save_inflight(queue, cancelled), ExitStack() as stack, futures.ThreadPoolExecutor(2) as admin, gate(cancelled):
        timers = timer_pools(stack)
        writer = csv.writer(out)

        def settle():
            for future in sorted(queue, key=lambda f: f.cancelled()):
                if future.done():
                    queue.remove(future)
                    row = future.result()
                    writer.writerow(row)
                    del cancelled.outstanding[future]
                    phase, role, key, _, _, latency, status, body = row
                    expected = 422 if role in ("control", "target") and key%100 == 0 else 200
                    require((status, body) == (expected, str(key)), row)
                    if stages:
                        expected_count, samples = stages[phase][role]
                        samples.append(latency)
                        if len(samples) == expected_count:
                            validate(role, samples)
                    buckets[role].append(latency)
                    if len(buckets[role]) == 100:
                        validate(role, buckets[role])
                        buckets[role].clear()
            for job in [checking, fault]:
                if job is not None and job.done():
                    job.result()

        def until(deadline):
            while True:
                guard()
                settle()
                require(not cancelled.is_set(), "pressure stopped")
                left = deadline-time.monotonic()
                if left <= 0:
                    break
                time.sleep(min(.025, left))

        for second, mode, launch in schedule(kind, seconds):
            until(start_time+second-.25)
            if mode:
                require(fault is None or fault.done(), "overlapping faults")
                if fault is not None:
                    fault.result()
                fault = submit_admin(admin, cancelled, probe_at, start_time+second, cancelled, second, mode)
            if second and second%10 == 0 and counts["order"] > 5:
                require(checking is None or checking.done(), "order verification stalled")
                end = counts["order"]-5
                if checking is not None:
                    checking.result()
                checking = submit_admin(admin, cancelled, subprocess.run,
                                        [BIN/"order", "check", str(order_from), str(end)],
                                        stdout=online, stderr=online, timeout=5, check=True)
                order_from = end+1
            for row in launch:
                until(start_time+row[0]-.25)
                require(len(queue) < 32, "in-flight limit")
                counts[row[2]] += 1
                queue.append(dispatch(timers, cancelled, start_time, row))
            if second%60 == 0:
                print(time.time(), second, counts, flush=True)
                os.fsync(out.fileno())
        until(start_time+seconds)
        if queue:
            futures.wait(queue, timeout=max(0, drain_deadline-time.monotonic()))
        settle()
        require(not queue, "undrained clients")
        for job in (checking, fault):
            if job:
                job.result(timeout=max(0, drain_deadline-time.monotonic()))
        for role, bucket in buckets.items():
            if bucket:
                validate(role, bucket)
        os.fsync(out.fileno())
    atomic("end.json", dict(mono=time.monotonic(), utc=time.time(), counts=counts))
    return counts, drain_deadline


def run(kind, seconds):
    for port in PORT.values():
        with socket.socket() as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s.bind(("127.0.0.1", port))
    with open("dependencies.log", "x") as log:
        subprocess.run([HERE/"dependencies.sh", "status", DB], check=True, stdout=log, timeout=15)
    for role in ("mysql", "redis"):
        owner(role, int((DB/(role+".pid")).read_text()))
    owner("load", os.getpid())
    subprocess.run([BIN/"order", "init"], check=True, timeout=15)
    for role in COMMAND:
        start(role)
    with open("stderr.log", "ab") as log:
        PROCESSES["monitor"] = subprocess.Popen([sys.executable, "-B", HERE/"monitor.py"], stderr=log)
    wait_until(lambda: Path("heartbeat.json").exists(), 5)
    time.sleep(10)
    guard()
    if kind in ("pilot", "long"):
        global TTL_START, TTL_MIN
        ttl_command = "ttl" if kind == "long" else "preview"
        TTL_MIN = 96*3600 if kind == "long" else 1800
        TTL_START = time.monotonic()
        with open("ttl.jsonl","xb") as out, open("stderr.log","ab") as log:
            PROCESSES["ttl"] = subprocess.Popen([BIN/"tasks", ttl_command], stdout=out, stderr=log)
    counts, drain_deadline = run_load(kind, seconds)
    # End to end drain is bounded separately from the cost of reading raw evidence.
    def drained():
        for role in ("task", "worker"):
            data = metrics(role)
            if data["pending"] or data["lag"] or data.get("due", 0):
                return False
        return metrics("worker")["xlen"] == counts["order"] and metrics("task")["audited"] == counts["task"]
    wait_until(drained, max(0, drain_deadline-time.monotonic()))
    finished = time.monotonic()
    atomic("drained.json", dict(mono=finished, utc=time.time()))
    require(finished <= drain_deadline, "drain budget")
    if kind in ("pilot", "long"):
        # Only this observation may continue past the load window.
        while PROCESSES["ttl"].poll() is None:
            guard()
            time.sleep(1)
        guard()
    time.sleep(10)
    guard()
    for name, cmd, total in [("order", "evidence", counts["order"]), ("tasks", "export", counts["task"])]:
        with open(name+".jsonl", "x") as out:
            subprocess.run([BIN/name, cmd, str(total)], check=True, stdout=out, timeout=1200)
    guard()


def finish():
    errors = []
    try:
        Path("stop-monitor").touch()
    except OSError as exc:
        # A full evidence volume must not bypass child shutdown.
        errors.append(f"stop-monitor marker: {exc}")
    if "monitor" in PROCESSES:
        try:
            require(PROCESSES["monitor"].wait(5) == 0, "monitor failed")
        except subprocess.TimeoutExpired:
            errors.append("monitor did not stop")
            try:
                stop("monitor")
            except Exception as e:
                errors.append(str(e))
        except Exception as e:
            errors.append(str(e))
    if "ttl" in PROCESSES:
        try:
            stop("ttl")
        except Exception as e:
            errors.append(str(e))
    for role in reversed(COMMAND):
        if role in PROCESSES:
            try:
                stop(role)
            except Exception as e:
                errors.append(str(e))
    atomic("exit.json", {k: v.poll() for k,v in PROCESSES.items()})
    require(not errors, errors)


def abort(*_):
    raise RuntimeError("operator stop")


if __name__ == "__main__":
    DB = Path(os.environ["SOAK_DIR"])
    RUN = os.environ["SOAK_RUN"]
    parser = argparse.ArgumentParser()
    parser.add_argument("kind", choices=("smoke", "steps", "pilot", "long"))
    parser.add_argument("bin", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--duration", type=int, default=98*3600, help="long observation, seconds")
    args = parser.parse_args()
    BIN = args.bin.resolve()
    length = {"smoke": 32, "steps": 60, "pilot": 1800, "long": args.duration}[args.kind]
    exclusive = (BIN/"exclusive").read_text().strip() == "1"
    if args.kind == "long":
        require(exclusive, "long runs need default exclusive retention")
        require(length >= 96*3600, "minimum 96h")
    os.umask(0o077)
    procs = int(os.environ.get("GOMAXPROCS", "1"))
    require(procs > 0, "GOMAXPROCS must be positive")
    os.environ["GOMAXPROCS"] = str(procs)
    pair = os.environ.get("SOAK_RPC_CPUS")
    RPC_CPUS = [int(n) for n in pair.split(",")] if pair else []
    if RPC_CPUS:
        require(len(RPC_CPUS) == 2 and len(set(RPC_CPUS)) == 2 and
                set(RPC_CPUS) <= os.sched_getaffinity(0), "two distinct available RPC CPUs required")
    lock = (DB/".hf-soak").open("rb")
    fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
    instance = (DB/".run.lock").open("a")
    fcntl.flock(instance, fcntl.LOCK_EX | fcntl.LOCK_NB)
    args.out.mkdir()
    os.chdir(args.out)
    source = {str(p.relative_to(HERE)): digest(p) for p in HERE.rglob("*") if p.suffix in (".go", ".py", ".sh", ".c")}
    hashes = {n: digest(BIN/n) for n in ("rpc", "order", "tasks", "launch.so")}
    framework = os.environ["SOAK_SHA"]
    require(len(framework) == 40 and framework in (BIN/"build.txt").read_text().splitlines(), "build SHA")
    require([f"{v}  {n}" for n,v in hashes.items()] == (BIN/"SHA256SUMS").read_text().splitlines(),
            "build artifact hashes")
    configure(BIN/"launch.so")
    atomic("config.json", dict(protocol=4, run=RUN, kind=args.kind, exclusive=exclusive, seconds=length, binaries=hashes, source=source,
                               gomaxprocs=procs, rpc_cpus=RPC_CPUS, cpus=sorted(os.sched_getaffinity(0)), framework=framework))
    signal.signal(signal.SIGTERM, abort)
    try:
        try:
            run(args.kind, length)
        except BaseException as cause:
            try:
                finish()
            except BaseException as cleanup:
                cause.add_note(f"cleanup: {cleanup!r}")
            raise
        else:
            finish()
        final = {n: digest(BIN/n) for n in hashes}
        scripts = {n: digest(HERE/n) for n in source}
        require(final == hashes and scripts == source, "binary or source changed")
        atomic("complete.json", dict(utc=time.time(), binaries=final, source=scripts))
    except BaseException as e:
        try:
            Path("failure.txt").write_text(repr(e))
        except OSError as exc:
            e.add_note(f"failure evidence: {exc}")
        raise

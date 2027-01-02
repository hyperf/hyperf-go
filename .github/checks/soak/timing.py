"""Bounded flight recorder for the external load process. All *_ns use CLOCK_MONOTONIC except utc_ns."""
from collections import deque
import ctypes as c
import errno
import http.client
import os
import socket
from pathlib import Path
import threading
import time

from monitor import PORT, CG, atomic
from workload import MAX_LATE_MS


def counters():
    # Readers may themselves be descheduled. Preserve the read interval.
    snapshot = {"begin_ns": time.monotonic_ns()}
    for field, source in (("cpu", CG/"cpu.stat"), ("schedstat", Path("/proc/thread-self/schedstat")),
                          ("proc", Path("/proc/stat"))):
        try:
            raw = source.read_text()
            if field == "proc":
                snapshot["steal_ticks"] = {p[0]: int(p[8]) for p in map(str.split, raw.splitlines())
                                           if p and p[0].startswith("cpu") and len(p) >= 9}
            else:
                snapshot[field] = raw.strip()
        except OSError as error:
            snapshot[field] = str(error)
    snapshot["end_ns"] = time.monotonic_ns()
    return snapshot


class StopSignal(threading.Event):
    """The first detected fault wins. Cancel other slots before any diagnostic I/O."""
    def __init__(self):
        super().__init__()
        self.recent = deque(maxlen=96)
        # Owned by the scheduler. A 4 s timeout can outlive the recent ring.
        self.outstanding = {}
        self.first = threading.Lock()
        self.failed_slot = None
        self.cause = None
        self.flag = c.c_int()

    def is_set(self):
        return super().is_set() or bool(_lib.state(c.byref(self.flag))) or Path("STOP").exists()

    def set(self):
        _lib.cancel(c.byref(self.flag))
        super().set()

    def fail(self, error, slot=None):
        # A native error closed the gate before Python got the GIL back.
        # A cancelled sibling must not replace the original failure.
        # CDLL releases the GIL even in cancel(). Serialize Python failures
        # across that call so a sibling cannot replace the triggering 504.
        with self.first:
            if self.cause is not None:
                return
            if _lib.cancel(c.byref(self.flag)) == 1 and not (slot and slot.get("first_native_error")):
                self.set()
                return
            self.failed_slot = slot
            self.cause = error
        self.set()
        record = dict(mono_ns=time.monotonic_ns(), utc_ns=time.time_ns(),
                      tid=threading.get_native_id(), reason=repr(error))
        if slot:
            record.update(role=slot["role"], key=slot["key"])
        try:
            record["at_stop"] = counters()
            atomic("first-error.json", record)
        except OSError as exc:
            error.add_note(f"first error evidence: {exc}")

    def dump(self):
        # Called only after all timer threads have joined. Include losing timers
        # and cancelled, unsent and indeterminate slots, not just successful HTTP.
        slots = {id(s): s for s in self.recent}
        slots.update((id(s), s) for s in self.outstanding.values())
        if self.failed_slot:
            slots[id(self.failed_slot)] = self.failed_slot
        atomic("last-slots.json", sorted(slots.values(), key=lambda s: s["planned_ns"]))


class Stamps(c.Structure):
    _fields_ = [(key, c.c_int64) for key in (
        "entered", "awake", "claimed", "call", "connect", "connected",
        "write_gate", "written", "attempted", "error", "first", "failed")]


_lib = None


def configure(path):
    global _lib
    lib = c.CDLL(str(path.resolve(strict=True)))
    flag = c.POINTER(c.c_int)
    lib.launch_limit.argtypes, lib.launch_limit.restype = [], c.c_int64
    lib.stamps_size.argtypes, lib.stamps_size.restype = [], c.c_size_t
    if lib.launch_limit() != MAX_LATE_MS * 1_000_000 or lib.stamps_size() != c.sizeof(Stamps):
        raise ValueError("incompatible launch library")
    for f in (lib.state, lib.cancel):
        f.argtypes, f.restype = [flag], c.c_int
    lib.launch.argtypes = [flag, flag, c.c_int64, c.c_ushort, c.c_char_p, c.c_size_t, c.POINTER(Stamps)]
    lib.launch.restype = c.c_int
    _lib = lib


def prepare(role, path):
    port = PORT[role]
    if not 1 <= port <= 65535 or not path.startswith("/") or "\r" in path or "\n" in path:
        raise ValueError("invalid loopback request")
    # Match HTTPConnection.request("GET", path), including the default headers.
    wire = (f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
            "Accept-Encoding: identity\r\n\r\n").encode("ascii")
    return c.c_int(), port, wire


def compete(slot, stop, cpu, prepared):
    claim, port, wire = prepared
    t = Stamps()
    tid = threading.get_native_id()
    fd = _lib.launch(c.byref(stop.flag), c.byref(claim), slot["planned_ns"], port,
                     wire, len(wire), c.byref(t))
    try:
        returned = time.monotonic_ns()
        slot["timers"].append(dict(cpu=cpu, tid=tid, entered_ns=t.entered, awake_ns=t.awake,
                                   python_return_ns=returned))
        if fd == -2:
            return None
        slot.update(winner=cpu, tid=tid, utc_ns=time.time_ns(), python_return_ns=returned)
        for name in ("claimed", "call", "connect", "connected", "write_gate", "written", "failed"):
            stamp = getattr(t, name)
            if stamp:
                slot[name+"_ns"] = stamp
        if t.attempted:
            slot["delivery"] = "written" if t.written else "unknown"
        if fd < 0:
            slot.update(first_native_error=bool(t.first), native_errno=t.error)
            if t.error == errno.ETIMEDOUT:
                stage = next(k for k in ("written_ns", "write_gate_ns", "connect_ns", "call_ns")
                             if k in slot)
                delay = (max(slot[stage], t.failed if stage == "connect_ns" else 0)-slot["planned_ns"])/1e6
                reason = "unverified launch" if t.attempted else "launch delay"
                raise RuntimeError(f"{reason} {slot['role']} {slot['key']}: {delay:.6f} ms ({stage})")
            if t.error == errno.ECANCELED:
                raise RuntimeError("pressure stopped")
            raise OSError(t.error, os.strerror(t.error))
        return socket.socket(fileno=fd)
    except BaseException:
        if fd >= 0:
            os.close(fd)
        raise


def read_reply(slot, sock):
    sock.settimeout(4)
    with http.client.HTTPResponse(sock, method="GET") as response:
        response.begin()
        slot["headers_ns"] = time.monotonic_ns()
        slot["status"] = response.status
        body = response.read().decode()
        slot["read_ns"] = time.monotonic_ns()
        slot["delivery"] = "reply"
        return response.status, body

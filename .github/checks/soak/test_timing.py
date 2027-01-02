"""Isolated timer and transport controls. No database, service or external endpoint."""
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import chdir
import csv
from http.server import BaseHTTPRequestHandler, HTTPServer
import ctypes
import json
import os
import socket
import subprocess
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch

import monitor
import run
import timing
import verify


def setUpModule():
    source = Path(__file__).resolve().parent
    directory = tempfile.TemporaryDirectory()
    unittest.addModuleCleanup(directory.cleanup)
    dest = Path(directory.name)
    cc = ["cc", "-std=c11", "-O2", "-Wall", "-Wextra", "-Werror"]
    subprocess.run([*cc, "-o", dest/"test", source/"launch_test.c"], check=True)
    subprocess.run([dest/"test"], check=True)
    subprocess.run([*cc, "-fPIC", "-shared", "-o", dest/"launch.so", source/"launch.c"], check=True)
    timing.configure(dest/"launch.so")


def example():
    return dict(role="control", key=738, planned_ns=1_000_000_000, delivery="unsent", timers=[])


class TimingTests(unittest.TestCase):
    def test_ready_pair_crossing_batch_boundary(self):
        # Complete 100 and 101 together. With a set, putting 101 in the
        # earlier hash bucket can hide the second slow reply in batch one.
        class Reply(Future):
            def __hash__(self):
                return self.rank

        for first in (100, 101):
            pending = []

            def dispatch(timers, stop, start, row):
                _, phase, role, key = row
                job = Reply()
                job.rank = 0 if key == first else 1
                stop.outstanding[job] = dict(planned_ns=key)
                delay = 260 if key in (10, 100) else 2
                status = 422 if key == 100 else 200
                data = (phase, role, key, 0, 1, delay, status, str(key))
                if key in (1, 100):
                    pending.append((job, data))
                else:
                    job.set_result(data)
                # ID 2 must settle before the still-pending ID 1.
                if key in (3, 101):
                    for future, data in pending:
                        future.set_result(data)
                    pending.clear()
                return job

            plan = [(0, None, [(0, "steady", "control", k) for k in range(1, 102)])]
            with self.subTest(first=first), tempfile.TemporaryDirectory() as directory, chdir(directory), \
                    patch.object(run, "schedule", return_value=plan), patch.object(run, "guard"), \
                    patch.object(run, "dispatch", dispatch), patch.object(run, "time") as clock:
                clock.monotonic.side_effect = range(1000)
                clock.time.return_value = 0
                with self.assertRaisesRegex(ValueError, "latency budget control"):
                    run.run_load("smoke", 1)
                with open("requests.csv") as source:
                    rows = list(csv.reader(source))
                self.assertEqual([int(r[2]) for r in rows], [2, 1, *range(3, 101)])
                self.assertIn("control,101,", Path("inflight.csv").read_text())
                self.assertFalse(Path("end.json").exists())

    def test_replay_settled_batches_and_remainder(self):
        def replies(slow):
            for key in range(1, 211):
                for role in ("control", "target"):
                    latency = "250.000001" if (role, key) in slow else "2"
                    yield ["steady", role, str(key), "0", "1", latency,
                           "422" if key%100 == 0 else "200", str(key)]

        separate = {("control", 100), ("control", 101), ("target", 7)}
        self.assertEqual(len(list(verify.checked_requests(replies(separate)))), 420)
        for extra in (("control", 10), ("target", 210)):
            with self.subTest(extra=extra), self.assertRaisesRegex(ValueError, "latency budget "+extra[0]):
                list(verify.checked_requests(replies(separate | {extra})))
        rows = list(replies({("control", 10), ("control", 100)}))
        with self.assertRaisesRegex(ValueError, "latency budget control"):
            list(verify.checked_requests(rows))
        # Simulate ID 101 settling before ID 100. Sorting by ID would
        # incorrectly put both slow responses back in the first batch.
        rows[198], rows[200] = rows[200], rows[198]
        self.assertEqual(list(verify.checked_requests(rows)), rows)

    def test_stop_before_wake(self):
        for via_file in (True, False):
            with tempfile.TemporaryDirectory() as directory, chdir(directory), socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                listener.listen()
                listener.setblocking(False)
                stop = timing.StopSignal()
                with patch.dict(timing.PORT, control=listener.getsockname()[1]), ThreadPoolExecutor(2) as pool:
                    job = run.dispatch({0: pool, 1: pool}, stop, time.monotonic()+.1,
                                       (0, "steady", "control", 738))
                    if via_file:
                        Path("STOP").touch()
                    else:
                        stop.set()
                    with self.assertRaisesRegex(RuntimeError, "pressure stopped"):
                        job.result(timeout=2)
                with self.assertRaises(BlockingIOError):
                    listener.accept()
                self.assertEqual(stop.recent[0]["delivery"], "unsent")

    def test_refused_connect_stops_without_leaking(self):
        with tempfile.TemporaryDirectory() as directory, chdir(directory), socket.socket() as reserved:
            reserved.bind(("127.0.0.1", 0))
            stop = timing.StopSignal()
            before = len(os.listdir("/proc/self/fd"))
            with patch.dict(timing.PORT, control=reserved.getsockname()[1]), ThreadPoolExecutor(4) as pool:
                job = run.dispatch(dict.fromkeys(range(4), pool), stop, time.monotonic()+.04,
                                   (0, "steady", "control", 738))
                with self.assertRaises(ConnectionRefusedError):
                    job.result(timeout=2)
            self.assertEqual(len(os.listdir("/proc/self/fd")), before)
            self.assertTrue(stop.is_set())
            self.assertEqual(stop.recent[0]["delivery"], "unsent")
            self.assertTrue(stop.recent[0]["first_native_error"])

    def test_replay_late_slot_preserves_first_failure(self):
        with tempfile.TemporaryDirectory() as directory, chdir(directory):
            cancelled = timing.StopSignal()
            with self.assertRaisesRegex(RuntimeError, "launch delay"):
                with run.save_inflight(set(), cancelled), ThreadPoolExecutor(2) as pool:
                    job = run.dispatch({0: pool, 1: pool}, cancelled, time.monotonic()-.102,
                                       (0, "steady", "control", 738))
                    with self.assertRaisesRegex(RuntimeError, "launch delay"):
                        job.result(timeout=2)
                    raise RuntimeError("later cleanup failure")
            error = json.loads(Path("first-error.json").read_text())
            self.assertEqual(error["key"], 738)
            self.assertIn("call_ns", error["reason"])
            self.assertIn("at_stop", error)
            slots = json.loads(Path("last-slots.json").read_text())
            self.assertEqual(len(slots), 1)
            self.assertEqual(len(slots[0]["timers"]), 2)
            self.assertEqual(slots[0]["delivery"], "unsent")

    def test_cancelled_sibling_cannot_replace_native_failure(self):
        with tempfile.TemporaryDirectory() as directory, chdir(directory):
            stop = timing.StopSignal()
            slot = example()
            with self.assertRaisesRegex(RuntimeError, "launch delay") as failure:
                timing.compete(slot, stop, 0, timing.prepare("control", "/"))
            self.assertTrue(stop.is_set())
            stop.fail(RuntimeError("secondary"))
            stop.fail(failure.exception, slot)
            self.assertIs(stop.cause, failure.exception)
            self.assertIn("launch delay", Path("first-error.json").read_text())

    def test_failure_during_join_cannot_complete(self):
        with tempfile.TemporaryDirectory() as directory, chdir(directory):
            stop = timing.StopSignal()
            with self.assertRaisesRegex(ValueError, "late worker failure"):
                with run.save_inflight(set(), stop):
                    stop.fail(ValueError("late worker failure"))
            self.assertTrue(Path("first-error.json").exists())

    def test_monitor_marker_error_still_stops_owned_processes(self):
        with tempfile.TemporaryDirectory() as directory, chdir(directory):
            Path("stop-monitor").mkdir()
            child = Mock()
            child.poll.return_value = 0
            with patch.dict(run.PROCESSES, {"order": child}, clear=True), \
                    patch.object(Path, "touch", side_effect=OSError("no space")), \
                    patch.object(run, "stop") as stop:
                with self.assertRaisesRegex(ValueError, "no space"):
                    run.finish()
                stop.assert_called_once_with("order")

    def test_failure_survives_ring_eviction(self):
        with tempfile.TemporaryDirectory() as directory, chdir(directory):
            stop = timing.StopSignal()
            failing, slow = example(), dict(example(), key=739)
            stop.outstanding[object()] = slow
            stop.recent.extend([failing, slow])
            stop.recent.extend(dict(example(), key=i) for i in range(100))
            stop.fail(TimeoutError("test"), failing)
            stop.dump()
            slots = json.loads(Path("last-slots.json").read_text())
            self.assertEqual(len(slots), 98)
            self.assertEqual({s["key"] for s in slots}, set(range(4, 100)) | {738, 739})

    def test_probe_cancellation_during_connect(self):
        stop = timing.StopSignal()
        conn = monitor.ProbeConnection("target", 1, stop)
        wire = Mock()

        def connect():
            conn.sock = wire
            stop.set()

        with patch.object(conn, "connect", side_effect=connect):
            with self.assertRaisesRegex(RuntimeError, "stop probe"):
                conn.send(b"request")
        wire.sendall.assert_not_called()

    def test_admin_failure_stops_before_settle(self):
        with tempfile.TemporaryDirectory() as directory, chdir(directory):
            stop = timing.StopSignal()
            with ThreadPoolExecutor(1) as pool:
                run.submit_admin(pool, stop, int, "invalid")
                self.assertTrue(stop.wait(2))
            self.assertIsInstance(stop.cause, ValueError)

    def test_scrape_intervals(self):
        rows = []
        for i in range(20):
            start = i*10**9
            stats = {r: dict(pid=1, birth=1, rss=i, goroutines=0, fd=0,
                             scrape_start_ns=start+1, scrape_end_ns=start+2)
                     for r in set(monitor.PORT) | {"load", "mysql", "redis"}}
            rows.append(dict(seq=i, mono=i, utc=i, boot="test", sample_end_ns=start+3,
                             processes=stats, free=6*1024**3, working=0))
        self.assertEqual(verify.continuity(9, 10, rows, True)["idle"]["task"]["rss"], 8)
        rows[7]["sample_end_ns"] = 8*10**9+1
        with self.assertRaisesRegex(ValueError, "overlapping samples"):
            verify.continuity(9, 10, rows, True)
        rows[7]["sample_end_ns"] = 7*10**9+1
        with self.assertRaisesRegex(ValueError, "invalid service interval"):
            verify.continuity(9, 10, rows, True)

    def test_real_reply_and_failure_record(self):
        for status in (200, 504):
            with self.subTest(status=status):
                hits = []

                class Handler(BaseHTTPRequestHandler):
                    def do_GET(self):
                        hits.append(self.path)
                        self.send_response(status)
                        self.end_headers()
                        self.wfile.write(b"8026" if status == 200 else b"deadline")

                    def log_message(self, *args):
                        pass

                plan = [(0, None, [(0, "steady", "target", 8026)])]
                with tempfile.TemporaryDirectory() as directory, chdir(directory), \
                        HTTPServer(("127.0.0.1", 0), Handler) as server, \
                        patch.dict(timing.PORT, target=server.server_port), \
                        patch.object(run, "guard"), patch.object(run, "schedule", return_value=plan):
                    server.timeout = 3
                    worker = threading.Thread(target=server.handle_request)
                    worker.start()
                    try:
                        if status == 504:
                            with self.assertRaisesRegex(ValueError, "504"):
                                run.run_load("smoke", 1)
                            error = json.loads(Path("first-error.json").read_text())
                            self.assertEqual((error["role"], error["key"]), ("target", 8026))
                            self.assertIn("504", error["reason"])
                            contents = Path("requests.csv").read_text() + Path("inflight.csv").read_text()
                            self.assertEqual(contents.count(",504,deadline"), 1)
                            self.assertFalse(Path("end.json").exists())
                        else:
                            counts, _ = run.run_load("smoke", 1)
                            self.assertEqual(counts["target"], 1)
                            self.assertTrue(Path("end.json").exists())
                            self.assertFalse(Path("first-error.json").exists())
                    finally:
                        worker.join(4)
                    self.assertEqual(hits, ["/q999/x?id=8026"])

    def test_only_one_write(self):
        self.check_one_write(False)

    def test_write_while_python_holds_gil(self):
        # Force a pause after prequeueing, spanning the whole launch window.
        # The local server is also Python, so reads must wait for the GIL.
        self.check_one_write(True)

    def check_one_write(self, hold):
        hits = []

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                hits.append((self.path, self.headers.get("Host"), self.headers.get("Accept-Encoding")))
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"738")

            def log_message(self, *args):
                pass

        with tempfile.TemporaryDirectory() as directory, chdir(directory), \
                HTTPServer(("127.0.0.1", 0), Handler) as server, \
                patch.dict(timing.PORT, control=server.server_port):
            server.timeout = 2
            worker = threading.Thread(target=server.handle_request)
            worker.start()
            cancelled = timing.StopSignal()
            try:
                with ThreadPoolExecutor(4) as pool:
                    due = time.monotonic()+(.25 if hold else .05)
                    job = run.dispatch(dict.fromkeys(range(4), pool), cancelled, due,
                                       (0, "steady", "control", 738))
                    if hold:
                        pause = ctypes.PyDLL(None).usleep
                        pause.argtypes, pause.restype = [ctypes.c_uint], ctypes.c_int
                        time.sleep(max(0, due-.04-time.monotonic()))
                        begin = time.monotonic_ns()
                        self.assertEqual(pause(160000), 0)
                    row = job.result(timeout=4)
            finally:
                worker.join(3)
            self.assertEqual(row[-2:], (200, "738"))
            self.assertEqual(hits, [("/q999/x?id=738", f"127.0.0.1:{server.server_port}", "identity")])
            slot = cancelled.recent[0]
            self.assertEqual(len(slot["timers"]), 4)
            self.assertEqual(slot["delivery"], "reply")
            times = [slot[k+"_ns"] for k in ("queued", "planned", "claimed", "call", "connect",
                                              "connected", "write_gate", "written", "python_return", "headers", "read")]
            if hold:
                self.assertTrue(all(t["entered_ns"] <= begin for t in slot["timers"]))
                self.assertLess(begin, slot["planned_ns"])
                self.assertLessEqual(slot["written_ns"]-slot["planned_ns"], 100_000_000)
                self.assertGreater(slot["python_return_ns"]-slot["planned_ns"], 100_000_000)
            self.assertEqual(times, sorted(times))
            self.assertEqual(row[4], (slot["written_ns"]-slot["planned_ns"])/1e6)


if __name__ == "__main__":
    unittest.main()

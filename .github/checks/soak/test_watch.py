import json
from pathlib import Path
import tempfile
import unittest

from watch import Watch


class MonitorTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(dir=Path(__file__).parent)
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name)
        self.cfg = dict(protocol=2, run="abc", kind="smoke", seconds=32, source={"a": "b"}, binaries={"x": "y"})
        self.write("config", self.cfg)
        self.write("start", dict(utc=1000, mono=70000))
        self.write("heartbeat", dict(seq=10, utc=1000, mono=70000))
        self.csv = self.path / "requests.csv"
        self.csv.write_bytes(b"steady,control,1,0,10,15,200,1\r\n")
        self.watch = Watch(self.path, "abc")
        self.assertFalse(self.watch.poll(1000.2))

    def write(self, name, data):
        (self.path / (name + ".json")).write_text(json.dumps(data))

    def test_time(self):
        self.assertFalse(self.watch.poll(1001.5))
        for now in (1002, 999):
            with self.assertRaisesRegex(ValueError, "heartbeat"):
                self.watch.poll(now)
        for seq, utc, mono in [(9, 1001, 70001), (10, 1001, 70001), (12, 1001, 70001),
                               (11, 999, 70001), (11, 1001, 70000), (11, 1002, 70002),
                               (11, 1001, 70000.3), (11, 1001, float("nan"))]:
            self.write("heartbeat", dict(seq=seq, utc=utc, mono=mono))
            with self.assertRaisesRegex(ValueError, "heartbeat"):
                self.watch.poll(1001)
        self.write("heartbeat", dict(seq=11, utc=1001, mono=70001))
        self.assertFalse(self.watch.poll(1001.2))

    def test_dispatch(self):
        with self.csv.open("ab") as f:
            f.write(b"steady,target,1,0.1,101,120,200,1")
        self.assertFalse(self.watch.poll(1000.3))
        with self.csv.open("ab") as f:
            f.write(b"\r\n")
        with self.assertRaisesRegex(ValueError, "launch delay"):
            self.watch.poll(1000.4)
        self.csv.write_bytes(b"")
        with self.assertRaisesRegex(ValueError, "truncated"):
            self.watch.poll(1000.5)

    def test_stalled(self):
        self.write("start", dict(utc=994, mono=69994))
        with self.assertRaisesRegex(ValueError, "dispatch stalled"):
            self.watch.poll(1000.3)

    def test_native_protocol_preserves_launch_cap(self):
        self.write("config", dict(self.cfg, protocol=4))
        self.csv.write_bytes(b"steady,control,1,0,100.000001,105,200,1\r\n")
        with self.assertRaisesRegex(ValueError, "launch delay"):
            Watch(self.path, "abc").poll(1000.2)

    def test_end_cannot_reset_drain_budget(self):
        self.write("config", dict(self.cfg, protocol=3))
        self.write("start", dict(utc=964, mono=69964))
        self.csv.write_bytes(b"steady,control,320,31.9,10,15,200,320\r\n")
        self.write("end", dict(utc=999, mono=69999))
        self.write("drained", dict(utc=1001.01, mono=70001.01))
        with self.assertRaisesRegex(ValueError, "drain budget"):
            Watch(self.path, "abc").poll(1000.4)

    def test_markers(self):
        with self.assertRaisesRegex(ValueError, "unexpected"):
            Watch(self.path, "other")
        self.write("start", dict(utc=967, mono=69967))
        self.csv.write_bytes(b"steady,control,320,31.9,10,15,200,320\r\n")
        self.write("end", dict(utc=999, mono=69999))
        self.write("drained", dict(utc=999.1, mono=69999.1))
        (self.path / "stop-monitor").touch()
        observer = Watch(self.path, "abc")
        self.assertFalse(observer.poll(1003))
        with self.assertRaisesRegex(ValueError, "stale"):
            observer.poll(1076)
        self.write("complete", dict(utc=1005, source={"a": "b"}, binaries={"x": "y"}))
        with self.assertRaisesRegex(ValueError, "invalid completion"):
            observer.poll(1005)
        exits = dict.fromkeys("order task worker control control-peer target target-peer monitor".split(), 0)
        self.write("exit", dict(exits, order=1))
        with self.assertRaisesRegex(ValueError, "unclean"):
            observer.poll(1005)
        self.write("exit", exits)
        self.assertTrue(observer.poll(1005))
        for name in ("STOP", "failure.txt", "first-error.json"):
            (self.path / name).touch()
            with self.assertRaisesRegex(ValueError, "aborted"):
                observer.poll(1005)
            (self.path / name).unlink()


if __name__ == "__main__":
    unittest.main()

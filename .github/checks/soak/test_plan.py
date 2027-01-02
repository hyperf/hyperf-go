"""Fast, offline tests. Synthetic inputs are never observations."""
from collections import Counter
import unittest

from retention import check_ttl
from workload import FAULTS, fault_at, schedule, step


class PlanTests(unittest.TestCase):
    def test_pilot(self):
        launched, faults = Counter(), Counter()
        for _, mode, batch in schedule("pilot", 1800):
            if mode:
                faults[mode] += 1
            for _, _, role, key in batch:
                launched[role] += 1
                self.assertEqual(key, launched[role])
        self.assertEqual(launched, dict(control=19080, target=18600, order=1980, task=1980))
        self.assertEqual(faults, dict.fromkeys(FAULTS, 3))

    def test_treatment_lane(self):
        for kind, length in (("pilot", 1800), ("long", 96*3600)):
            counts = Counter()
            for second in range(length):
                if mode := fault_at(kind, second):
                    counts[mode] += 1
                    for delta in range(4):
                        phase, rates = step(kind, second+delta)
                        self.assertEqual((phase, rates[1]), ("fault", 0))
            self.assertEqual(counts, dict.fromkeys(FAULTS, 3))

    def test_missing_expiry(self):
        with self.assertRaisesRegex(ValueError, "incomplete TTL cycles"):
            check_ttl([])

    def test_legacy_ttl(self):
        with self.assertRaisesRegex(ValueError, "persistent legacy mode"):
            check_ttl([{"round": 1, "event": "insert", "exclusive": False,
                        "observation": {"id": "same", "seen_ms": 1}}])


if __name__ == "__main__":
    unittest.main()

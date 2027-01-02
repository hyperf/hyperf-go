"""Offline checker fixtures only. These are never timing or expiry evidence."""
import json
import unittest

from retention import check_ttl


def samples(preview):
    day = 86400000
    for cycle in range(1, 2 if preview else 4):
        start = 1000+(cycle-1)*(2*day+10000)
        end = 1800000 if preview else (2*day if cycle < 3 else 0)
        for elapsed in range(0, end+1, 10000):
            for key in ("same", "changed"):
                value = "mint" if key == "changed" and cycle == 2 else "tea"
                data = dict(id=key, seen_ms=start+elapsed, before_ms=start-2,
                            state="done", generation="0", attempts="1", value=value,
                            job_expire_ms=start+day-1, result_expire_ms=start+2*day-1,
                            body=json.dumps(dict(id=key, name="hf.trace.v1.jobs", payload=dict(body=value))))
                item = dict(round=cycle, event="both", observation=data)
                if not elapsed:
                    item.update(event="insert", exclusive=True)
                if elapsed >= day:
                    data.update(state="", generation="", attempts="", body="", job_expire_ms=-2)
                    item.update(event="result-only")
                if elapsed == 2*day:
                    data.update(value="", result_expire_ms=-2)
                    item.update(event="expired", lookup="not_found")
                if elapsed in (10000, day):
                    item.update(publish={value: "ok", value+"-conflict": "conflict"}, after=data.copy())
                yield item
    yield dict(event="retired", stream=dict(entries_added=2 if preview else 6, consumers=0,
                                           pending=0, lag=0, xlen=0, due=0, dead=0))


class RetentionTests(unittest.TestCase):
    def test_windows(self):
        check_ttl(samples(False))
        check_ttl(samples(True), preview=True)
        with self.assertRaises(ValueError):
            check_ttl(samples(True))

    def test_reject_missing_or_changed_evidence(self):
        for mutate in (
            lambda rows: rows[2].pop("publish"),
            lambda rows: rows[2]["after"].update(result_expire_ms=0),
            lambda rows: rows[2]["observation"].update(generation="1"),
            lambda rows: rows[0]["observation"].update(body='{"id":"other","name":"test"}'),
            lambda rows: rows.pop(-2),  # One ID stops at 1790 seconds.
            lambda rows: rows[-1]["stream"].update(consumers=1),
        ):
            rows = list(samples(True))
            mutate(rows)
            with self.assertRaises(ValueError):
                check_ttl(rows, preview=True)

import json
import unittest

from mcgw.common import build_message, build_schedule, validate_message
from mcgw.payload import make_base_payload


class CommonTests(unittest.TestCase):
    def test_message_roundtrip_and_validation(self):
        base, _ = make_base_payload(2048)
        m = build_message("t", "mqtt2coap", 7, 1, "src", base, 1024)
        self.assertEqual(len(m["payload"]), 1024)
        self.assertEqual(m["id"], "t-mqtt2coap-000007")
        self.assertEqual(validate_message(json.loads(json.dumps(m))), (True, "ok"))

    def test_validation_rejects_bad(self):
        base, _ = make_base_payload(256)
        m = build_message("t", "x", 1, 1, "s", base, 128)
        bad = dict(m, payload="rusak")
        self.assertFalse(validate_message(bad)[0])
        del m["id"]
        self.assertFalse(validate_message(m)[0])
        self.assertFalse(validate_message([1, 2])[0])

    def test_ramp_schedule(self):
        s = build_schedule("ramp", 10, 10, 10, 60.0)
        self.assertEqual(len(s), sum(range(10, 101, 10)))   # 550
        per = {}
        for off, rep, seq in s:
            per[rep] = per.get(rep, 0) + 1
            self.assertTrue((rep - 1) * 60 <= off < rep * 60)
        self.assertEqual([per[k] for k in range(1, 11)], list(range(10, 101, 10)))
        self.assertEqual([x[2] for x in s], list(range(1, 551)))

    def test_fixed_schedule(self):
        s = build_schedule("fixed", rate=20, count=200)
        self.assertEqual(len(s), 200)
        self.assertAlmostEqual(s[-1][0], 199 / 20)


if __name__ == "__main__":
    unittest.main()

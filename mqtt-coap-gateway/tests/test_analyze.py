"""Uji analisis dengan data sintetis (tanpa jaringan)."""
import json
import tempfile
import unittest
from pathlib import Path

import pandas as pd

from mcgw.analyze import analyze_run


def make_scenario(root: Path, name, direction, lose_every=0):
    d = root / name
    d.mkdir(parents=True)
    reps, rs, t0 = 3, 6.0, 1000.0
    meta = dict(name=name, direction=direction, mode="ramp", reps=reps, rep_seconds=rs, payload_size=1024,
                poll_interval=1.0)
    (d / "meta.json").write_text(json.dumps(meta))
    sent, rec, conv = [], [], []
    seq = 0
    for rep in range(1, reps + 1):
        for i in range(10 * rep):
            seq += 1
            ts = t0 + (rep - 1) * rs + i * rs / (10 * rep)
            mid = f"id{seq}"
            sent.append((mid, seq, rep, ts, f"h{seq}", 1200))
            if lose_every and seq % lose_every == 0:
                continue
            conv.append((direction, mid, seq, ts + .01, ts + .011, ts + .02, .01, "converted", "2.04"))
            rec.append((mid, ts + .05, f"h{seq}", 1, "conversion-server"))
    pd.DataFrame(sent, columns=["id", "sequence", "rep", "sent_ts", "payload_sha256", "payload_bytes"]).to_csv(d / "sent.csv", index=False)
    pd.DataFrame(rec, columns=["id", "recv_ts", "payload_sha256", "integrity_ok", "via"]).to_csv(d / "received.csv", index=False)
    pd.DataFrame(conv, columns=["direction", "id", "sequence", "receive_ts", "convert_start_ts", "convert_end_ts",
                                "convert_delay_s", "action", "detail"]).to_csv(d / "conversion.csv", index=False)
    pd.DataFrame({"ts": [t0 + k * .5 for k in range(-2, 40)], "cpu_percent": [5.0 + k % 7 for k in range(42)],
                  "cpu_percent_norm": [1.0] * 42, "rss_mb": [50.0] * 42}).to_csv(d / "resources.csv", index=False)


class AnalyzeTests(unittest.TestCase):
    def test_full_analysis(self):
        with tempfile.TemporaryDirectory() as tmp:
            run = Path(tmp)
            make_scenario(run, "R1_mqtt2coap", "mqtt2coap")
            make_scenario(run, "R2_coap2mqtt", "coap2mqtt", lose_every=2)
            out = analyze_run(run)
            per = pd.read_csv(out / "summary_per_rep.csv")
            r1 = per[per.scenario == "R1_mqtt2coap"]
            r2 = per[per.scenario == "R2_coap2mqtt"]
            self.assertTrue((r1.success_pct == 100).all())
            self.assertTrue(((r2.loss_pct - 50).abs() < 1e-9).all())
            self.assertAlmostEqual(r1.e2e_delay_mean_s.iloc[0], .05, places=6)
            self.assertAlmostEqual(r1.conv_delay_mean_s.iloc[0], .01, places=6)
            self.assertTrue(r1.cpu_mean_pct.notna().all())
            ov = pd.read_csv(out / "summary_overall.csv")
            self.assertEqual(int(ov.n_sent.iloc[0]), 60)
            for f in ("graph_e2e_delay.png", "graph_conversion_delay.png", "graph_cpu.png",
                      "table_success.csv", "table_loss.csv", "raw_all_messages.csv", "tables.md"):
                self.assertTrue((out / f).exists(), f)
            self.assertTrue((run / "R2_coap2mqtt" / "raw_messages.csv").exists())

    def test_nothing_received(self):
        with tempfile.TemporaryDirectory() as tmp:
            run = Path(tmp)
            make_scenario(run, "R1_mqtt2coap", "mqtt2coap")
            d = run / "R1_mqtt2coap"
            pd.DataFrame(columns=["id", "recv_ts", "payload_sha256", "integrity_ok", "via"]).to_csv(d / "received.csv", index=False)
            pd.DataFrame(columns=["direction", "id", "sequence", "receive_ts", "convert_start_ts", "convert_end_ts",
                                  "convert_delay_s", "action", "detail"]).to_csv(d / "conversion.csv", index=False)
            out = analyze_run(run)
            per = pd.read_csv(out / "summary_per_rep.csv")
            self.assertTrue((per.loss_pct == 100).all())


if __name__ == "__main__":
    unittest.main()

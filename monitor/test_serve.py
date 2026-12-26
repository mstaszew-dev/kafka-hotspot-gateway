import json
import tempfile
import unittest
from pathlib import Path

import serve


def stats(packets, size, wait=0, repeats=0, topic="client7_down_udp"):
    return {"topics": {topic: {"packets": packets, "bytes": size, "waitMs": wait, "repeats": repeats}}}


class RatesTest(unittest.TestCase):
    def test_rate_is_change_divided_by_time(self):
        out = serve.rates(stats(10, 1000, 100), stats(30, 11000, 500, 2), 5.0)
        self.assertEqual(out, {"client7_down_udp": {"kbps": 16.0, "pps": 4.0, "waitMs": 20.0, "repeats": 2}})

    def test_idle_topic_is_left_out(self):
        self.assertEqual(serve.rates(stats(10, 1000), stats(10, 1000), 5.0), {})

    def test_broker_restart_counts_from_zero(self):
        out = serve.rates(stats(100, 9000), stats(5, 625), 5.0)
        self.assertEqual(out["client7_down_udp"]["kbps"], 1.0)

    def test_new_topic_counts_from_zero(self):
        out = serve.rates({"topics": {}}, stats(5, 625), 5.0)
        self.assertEqual(out["client7_down_udp"]["kbps"], 1.0)

    def test_totals_merge_the_file_of_each_relay(self):
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "stats-client7-up.json").write_text(json.dumps(stats(1, 10, topic="client7_up_udp")))
            Path(tmp, "stats-client7-down.json").write_text(json.dumps(stats(2, 20)))
            Path(tmp, "stats-client8-up.json").write_text("not json")
            Path(tmp, "client7-up.mark").write_text("x")
            self.assertEqual(sorted(serve.read_totals(Path(tmp))["topics"]), ["client7_down_udp", "client7_up_udp"])

    def test_history_uses_the_oldest_sample_in_the_window(self):
        h = serve.History(window=5, keep=3)
        for second in range(8):
            h.add(float(second), stats(second, second * 1000))
        self.assertEqual(len(h.samples), 3)
        self.assertEqual(h.samples[-1]["t"], 7.0)
        self.assertEqual(h.samples[-1]["topics"]["client7_down_udp"]["kbps"], 8.0)


if __name__ == "__main__":
    unittest.main()

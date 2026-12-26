#!/usr/bin/env python3
"""Small local web page with per-protocol charts of the relay delivery counters."""
import argparse
import json
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


def rates(old, new, seconds):
    out = {}
    for topic, cur in new["topics"].items():
        prev = old["topics"].get(topic)
        if prev is None or cur["packets"] < prev["packets"]:
            prev = {"packets": 0, "bytes": 0, "waitMs": 0, "repeats": 0}
        packets = cur["packets"] - prev["packets"]
        repeats = cur["repeats"] - prev["repeats"]
        if packets == 0 and repeats == 0:
            continue
        out[topic] = {
            "kbps": round((cur["bytes"] - prev["bytes"]) * 8 / 1000 / seconds, 1),
            "pps": round(packets / seconds, 1),
            "waitMs": round((cur["waitMs"] - prev["waitMs"]) / packets, 1) if packets else 0.0,
            "repeats": repeats,
        }
    return out


def read_totals(stats_dir):
    topics = {}
    for path in stats_dir.glob("stats-*.json"):
        try:
            topics.update(json.loads(path.read_text())["topics"])
        except (OSError, ValueError, KeyError):
            pass
    return {"topics": topics}


class History:
    def __init__(self, window=5, keep=300):
        self.raw = deque(maxlen=window + 1)
        self.samples = deque(maxlen=keep)

    def add(self, now, counters):
        self.raw.append((now, counters))
        if len(self.raw) > 1:
            then, old = self.raw[0]
            self.samples.append({"t": now, "topics": rates(old, counters, now - then)})


def sample_forever(history, stats_dir, lock):
    while True:
        totals = read_totals(stats_dir)
        with lock:
            history.add(time.time(), totals)
        time.sleep(1)


def handler(history, stats_dir, page, lock):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/":
                self.reply("text/html; charset=utf-8", page.read_bytes())
            elif self.path == "/data":
                totals = read_totals(stats_dir)
                with lock:
                    body = json.dumps({"samples": list(history.samples), "totals": totals["topics"]})
                self.reply("application/json", body.encode())
            else:
                self.send_error(404)

        def reply(self, kind, body):
            self.send_response(200)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    return Handler


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--stats-dir", default="/var/lib/ap-relay")
    ap.add_argument("--port", type=int, default=8099)
    args = ap.parse_args()
    stats_dir = Path(args.stats_dir)
    history, lock = History(), threading.Lock()
    threading.Thread(target=sample_forever, args=(history, stats_dir, lock), daemon=True).start()
    page = Path(__file__).with_name("index.html")
    ThreadingHTTPServer(("127.0.0.1", args.port), handler(history, stats_dir, page, lock)).serve_forever()


if __name__ == "__main__":
    main()

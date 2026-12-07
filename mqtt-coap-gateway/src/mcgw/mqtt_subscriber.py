"""MQTT subscriber: menerima hasil translasi CoAP -> MQTT, memvalidasi integritas
(hash payload) dan mencatat received.csv (id, recv_ts, hash)."""
import argparse
import json
import logging
import os
import signal
import threading
import time

import paho.mqtt.client as mqtt

from .common import CsvWriter, TOPIC_C2M, add_net_args, ev, get_logger, sha256_text


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    add_net_args(p, coap=False)
    p.add_argument("--topic", default=TOPIC_C2M)
    p.add_argument("--out-dir", required=True)
    p.add_argument("--log-file", default=None)
    a = p.parse_args()

    log = get_logger("mqtt-subscriber", a.log_file)
    recv = CsvWriter(f"{a.out_dir}/received.csv",
                     ["id", "recv_ts", "payload_sha256", "integrity_ok", "via"])
    seen, ready, stop = set(), threading.Event(), threading.Event()

    def on_connect(c, u, flags, rc, props=None):
        c.subscribe(a.topic, qos=1)

    def on_subscribe(c, u, mid, rcs, props=None):
        ready.set()

    def on_message(c, u, msg):
        ts = time.time()
        try:
            d = json.loads(msg.payload)
            payload = d["payload"]
            mid = d["id"]
        except Exception as e:
            ev(log, "invalid_message", logging.WARNING, error=repr(e), bytes=len(msg.payload))
            return
        digest = sha256_text(payload)
        ok = int(digest == d.get("payload_sha256"))
        if mid in seen:
            ev(log, "duplicate", id=mid)
            return
        seen.add(mid)
        recv.write(mid, f"{ts:.6f}", digest, ok, "|".join(d.get("via", [])))
        ev(log, "received", id=mid, recv_ts=ts, integrity_ok=bool(ok), bytes=len(msg.payload))

    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"mqtt-subscriber-{os.getpid()}")
    c.on_connect, c.on_subscribe, c.on_message = on_connect, on_subscribe, on_message
    c.connect(a.mqtt_host, a.mqtt_port, keepalive=30)
    c.loop_start()
    if not ready.wait(15):
        raise SystemExit("gagal subscribe")
    for s in (signal.SIGTERM, signal.SIGINT):
        signal.signal(s, lambda *_: stop.set())
    ev(log, "READY", topic=a.topic)
    stop.wait()
    c.loop_stop()
    c.disconnect()
    recv.close()


if __name__ == "__main__":
    main()

"""MQTT publisher: membangkitkan pesan uji (id, sequence, sent_ts, source, payload)
sesuai jadwal ramp/fixed dan mencatat sent.csv."""
import argparse
import json
import logging
import os
import time

import paho.mqtt.client as mqtt

from .common import (CsvWriter, TOPIC_M2C, add_net_args, add_schedule_args, build_message,
                     build_schedule, ev, get_logger)
from .payload import make_base_payload


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    add_net_args(p, coap=False)
    add_schedule_args(p)
    p.add_argument("--topic", default=TOPIC_M2C)
    p.add_argument("--qos", type=int, default=1, choices=[0, 1, 2])
    a = p.parse_args()

    log = get_logger("mqtt-publisher", a.log_file)
    sent = CsvWriter(f"{a.out_dir}/sent.csv",
                     ["id", "sequence", "rep", "sent_ts", "payload_sha256", "payload_bytes"])
    base, gen = make_base_payload(a.payload_size)
    schedule = build_schedule(a.mode, a.base_per_min, a.reps, a.increment, a.rep_seconds,
                              a.rate, a.count)

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"mqtt-publisher-{os.getpid()}")
    client.connect(a.mqtt_host, a.mqtt_port, keepalive=30)
    client.loop_start()
    ev(log, "READY", broker=f"{a.mqtt_host}:{a.mqtt_port}", topic=a.topic, total=len(schedule),
       payload_generator=gen, payload_size=a.payload_size)

    t0 = time.time() + a.start_delay
    infos = []
    for off, rep, seq in schedule:
        time.sleep(max(0.0, t0 + off - time.time()))
        msg = build_message(a.run_tag, "mqtt2coap", seq, rep, a.source, base, a.payload_size)
        msg["sent_ts"] = time.time()
        body = json.dumps(msg).encode()
        info = client.publish(a.topic, body, qos=a.qos)
        sent.write(msg["id"], seq, rep, f"{msg['sent_ts']:.6f}", msg["payload_sha256"], len(body))
        ev(log, "sent", id=msg["id"], rep=rep, sent_ts=msg["sent_ts"], bytes=len(body),
           late_s=round(msg["sent_ts"] - (t0 + off), 4))
        infos.append(info)

    for info in infos:
        try:
            info.wait_for_publish(timeout=10)
        except Exception as e:
            ev(log, "publish_wait_error", logging.WARNING, error=repr(e))
    client.loop_stop()
    client.disconnect()
    sent.close()
    ev(log, "DONE", sent=len(infos))


if __name__ == "__main__":
    main()

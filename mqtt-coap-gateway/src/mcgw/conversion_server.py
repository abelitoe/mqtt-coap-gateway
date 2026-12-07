"""Conversion server dua arah.

MQTT -> CoAP : MQTT subscriber (topik TOPIC_M2C) + CoAP POST client ke /dest.
CoAP -> MQTT : CoAP GET client (polling /source, default 1 detik) + MQTT publisher ke TOPIC_C2M.

Fitur: validasi struktur pesan, ID & payload dipertahankan, deduplikasi (himpunan ID
yang sudah diproses + last_id), pencegahan loop (penanda `via`), log JSON terstruktur,
serta CSV conversion.csv berisi receive_ts / convert_end_ts untuk delay konversi."""
import argparse
import asyncio
import json
import logging
import os
import signal
import threading
import time

import aiocoap

from .common import (fix_windows_loop, CONVERSION_MARK, CsvWriter, RES_DEST, RES_SOURCE, TOPIC_C2M, TOPIC_M2C,
                     add_net_args, coap_uri, ev, get_logger, validate_message)

CONV_HEADER = ["direction", "id", "sequence", "receive_ts", "convert_start_ts",
               "convert_end_ts", "convert_delay_s", "action", "detail"]


class ConversionServer:
    def __init__(self, loop, log, csv, mqtt_client, coap_ctx, *, dest_uri, source_uri,
                 topic_c2m=TOPIC_C2M, coap_timeout=10.0, publish_timeout=5.0):
        self.loop, self.log, self.csv = loop, log, csv
        self.mqtt, self.coap = mqtt_client, coap_ctx
        self.dest_uri, self.source_uri = dest_uri, source_uri
        self.topic_c2m = topic_c2m
        self.coap_timeout, self.publish_timeout = coap_timeout, publish_timeout
        self.queue: asyncio.Queue = asyncio.Queue()   # antrean MQTT -> CoAP
        self.seen_m2c: set = set()
        self.seen_c2m: set = set()
        self.last_id = None

    # ---- jalur MQTT -> CoAP -------------------------------------------------
    def on_mqtt_message(self, client, userdata, msg):
        """Callback thread paho: stempel waktu terima, lalu serahkan ke event loop."""
        rx = time.time()
        self.loop.call_soon_threadsafe(self.queue.put_nowait, (msg.topic, msg.payload, rx))

    async def m2c_worker(self, wid: int):
        while True:
            topic, raw, rx = await self.queue.get()
            try:
                await self.process_mqtt(topic, raw, rx)
            except Exception as e:   # worker tidak boleh mati
                ev(self.log, "m2c_unhandled_error", logging.ERROR, error=repr(e))

    def _record(self, direction, mid, seq, rx, start, end, action, detail=""):
        delay = f"{end - rx:.6f}" if (end is not None and rx is not None) else ""
        self.csv.write(direction, mid, seq, f"{rx:.6f}" if rx else "",
                       f"{start:.6f}" if start else "", f"{end:.6f}" if end else "",
                       delay, action, detail)

    async def process_mqtt(self, topic, raw, rx):
        ev(self.log, "m2c_received", topic=topic, bytes=len(raw), receive_ts=rx)
        try:
            d = json.loads(raw)
            ok, why = validate_message(d)
        except Exception as e:
            d, ok, why = {}, False, f"JSON tidak valid: {e}"
        mid = d.get("id", "") if isinstance(d, dict) else ""
        seq = d.get("sequence", "") if isinstance(d, dict) else ""
        if not ok:
            ev(self.log, "m2c_validation", logging.WARNING, id=mid, ok=False, reason=why)
            self._record("mqtt2coap", mid, seq, rx, None, None, "invalid", why)
            return
        ev(self.log, "m2c_validation", id=mid, ok=True)
        if CONVERSION_MARK in d["via"]:
            ev(self.log, "m2c_skip_loop", logging.WARNING, id=mid)
            self._record("mqtt2coap", mid, seq, rx, None, None, "skip_loop")
            return
        if mid in self.seen_m2c:
            ev(self.log, "m2c_skip_duplicate", id=mid)
            self._record("mqtt2coap", mid, seq, rx, None, None, "skip_duplicate")
            return
        self.seen_m2c.add(mid)

        start = time.time()
        ev(self.log, "m2c_translate_start", id=mid, start_ts=start)
        out = dict(d)
        out["via"] = list(d["via"]) + [CONVERSION_MARK]
        body = json.dumps(out).encode()
        try:
            req = aiocoap.Message(code=aiocoap.POST, uri=self.dest_uri, payload=body)
            resp = await asyncio.wait_for(self.coap.request(req).response, self.coap_timeout)
            end = time.time()
            code = str(resp.code)
            ok_resp = resp.code.is_successful()
        except Exception as e:
            end = time.time()
            ev(self.log, "m2c_post_error", logging.ERROR, id=mid, error=repr(e))
            self._record("mqtt2coap", mid, seq, rx, start, end, "error", repr(e))
            return
        ev(self.log, "m2c_translate_end", id=mid, end_ts=end, coap_code=code,
           delay_s=round(end - rx, 6))
        self._record("mqtt2coap", mid, seq, rx, start, end,
                     "converted" if ok_resp else "error", code)

    # ---- jalur CoAP -> MQTT -------------------------------------------------
    async def poll_loop(self, interval: float):
        while True:
            t = time.time()
            try:
                await self.poll_once()
            except Exception as e:
                ev(self.log, "c2m_unhandled_error", logging.ERROR, error=repr(e))
            await asyncio.sleep(max(0.0, interval - (time.time() - t)))

    async def poll_once(self):
        poll_ts = time.time()
        try:
            req = aiocoap.Message(code=aiocoap.GET, uri=self.source_uri)
            resp = await asyncio.wait_for(self.coap.request(req).response, self.coap_timeout)
        except Exception as e:
            ev(self.log, "c2m_poll", logging.WARNING, poll_ts=poll_ts, result="error", error=repr(e))
            return
        rx = time.time()
        if resp.code == aiocoap.NOT_FOUND or not resp.payload:
            ev(self.log, "c2m_poll", poll_ts=poll_ts, result="empty")
            return
        if not resp.code.is_successful():
            ev(self.log, "c2m_poll", logging.WARNING, poll_ts=poll_ts, result=str(resp.code))
            return
        try:
            d = json.loads(resp.payload)
            ok, why = validate_message(d)
        except Exception as e:
            d, ok, why = {}, False, f"JSON tidak valid: {e}"
        if not ok:
            ev(self.log, "c2m_poll", logging.WARNING, poll_ts=poll_ts, result="invalid", reason=why)
            self._record("coap2mqtt", "", "", rx, None, None, "invalid", why)
            return
        mid, seq = d["id"], d["sequence"]
        if CONVERSION_MARK in d["via"]:
            ev(self.log, "c2m_poll", poll_ts=poll_ts, id=mid, result="skip_loop")
            return
        if mid == self.last_id or mid in self.seen_c2m:
            ev(self.log, "c2m_poll", poll_ts=poll_ts, id=mid, result="skip_duplicate")
            return
        self.seen_c2m.add(mid)
        self.last_id = mid
        ev(self.log, "c2m_poll", poll_ts=poll_ts, id=mid, result="new", receive_ts=rx)

        start = time.time()
        out = dict(d)
        out["via"] = list(d["via"]) + [CONVERSION_MARK]
        body = json.dumps(out).encode()
        try:
            info = self.mqtt.publish(self.topic_c2m, body, qos=1)
            await self.loop.run_in_executor(
                None, lambda: info.wait_for_publish(timeout=self.publish_timeout))
            published = info.is_published()
        except Exception as e:
            end = time.time()
            ev(self.log, "c2m_publish_error", logging.ERROR, id=mid, error=repr(e))
            self._record("coap2mqtt", mid, seq, rx, start, end, "error", repr(e))
            return
        end = time.time()
        ev(self.log, "c2m_publish", id=mid, published=published, end_ts=end,
           delay_s=round(end - rx, 6))
        self._record("coap2mqtt", mid, seq, rx, start, end,
                     "converted" if published else "error", "" if published else "publish timeout")


async def main_async(args):
    import paho.mqtt.client as mqtt

    log = get_logger("conversion-server", args.log_file)
    if args.topic_in == args.topic_out:
        raise SystemExit("topic_in dan topic_out tidak boleh sama (risiko loop)")
    csv = CsvWriter(f"{args.out_dir}/conversion.csv", CONV_HEADER)
    loop = asyncio.get_running_loop()

    subscribed = threading.Event()
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                         client_id=f"conversion-server-{os.getpid()}")

    def on_connect(c, userdata, flags, reason_code, properties=None):
        ev(log, "mqtt_connected", reason=str(reason_code))
        c.subscribe(args.topic_in, qos=1)

    def on_subscribe(c, userdata, mid, reason_codes, properties=None):
        ev(log, "mqtt_subscribed", topic=args.topic_in)
        subscribed.set()

    def on_disconnect(c, userdata, *a, **kw):
        ev(log, "mqtt_disconnected", logging.WARNING)

    client.on_connect, client.on_subscribe, client.on_disconnect = on_connect, on_subscribe, on_disconnect
    ctx = await aiocoap.Context.create_client_context()
    srv = ConversionServer(
        loop, log, csv, client, ctx,
        dest_uri=coap_uri(args.coap_host, args.coap_port, RES_DEST),
        source_uri=coap_uri(args.coap_host, args.coap_port, RES_SOURCE),
        topic_c2m=args.topic_out, coap_timeout=args.coap_timeout)
    client.on_message = srv.on_mqtt_message
    client.connect(args.mqtt_host, args.mqtt_port, keepalive=30)
    client.loop_start()
    if not await loop.run_in_executor(None, subscribed.wait, 15):
        raise SystemExit("gagal subscribe ke MQTT broker")

    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:   # Windows: proses dihentikan runner via terminate()
            pass
    tasks = [asyncio.create_task(srv.m2c_worker(i)) for i in range(args.workers)]
    tasks.append(asyncio.create_task(srv.poll_loop(args.poll_interval)))
    ev(log, "READY", mqtt=f"{args.mqtt_host}:{args.mqtt_port}", coap=f"{args.coap_host}:{args.coap_port}",
       topic_in=args.topic_in, topic_out=args.topic_out, poll_interval=args.poll_interval,
       workers=args.workers, pid=os.getpid())
    stop_task = asyncio.create_task(stop.wait())
    await asyncio.wait([*tasks, stop_task], return_when=asyncio.FIRST_COMPLETED)
    for t in tasks:
        t.cancel()
    client.loop_stop()
    client.disconnect()
    csv.close()
    ev(log, "stopped")


def main():
    p = argparse.ArgumentParser(description="Conversion server MQTT <-> CoAP")
    add_net_args(p)
    p.add_argument("--topic-in", default=TOPIC_M2C)
    p.add_argument("--topic-out", default=TOPIC_C2M)
    p.add_argument("--poll-interval", type=float, default=1.0, help="interval CoAP GET (detik)")
    p.add_argument("--workers", type=int, default=1, help="jumlah worker MQTT->CoAP")
    p.add_argument("--coap-timeout", type=float, default=10.0)
    p.add_argument("--out-dir", required=True)
    p.add_argument("--log-file", default=None)
    fix_windows_loop()
    asyncio.run(main_async(p.parse_args()))


if __name__ == "__main__":
    main()

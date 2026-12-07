"""CoAP client dengan dua subperintah:
  post : CoAP POST client - mengirim pesan ber-ID unik ke resource /source (arah CoAP -> MQTT)
  get  : CoAP GET client  - memverifikasi hasil translasi MQTT -> CoAP dengan polling /dest
"""
import argparse
import asyncio
import json
import logging
import time

import aiocoap

from .common import (fix_windows_loop, CsvWriter, RES_DEST, RES_SOURCE, add_net_args, add_schedule_args,
                     build_message, build_schedule, coap_uri, ev, get_logger, sha256_text)
from .payload import make_base_payload


async def run_post(a):
    log = get_logger("coap-post-client", a.log_file)
    sent = CsvWriter(f"{a.out_dir}/sent.csv",
                     ["id", "sequence", "rep", "sent_ts", "payload_sha256", "payload_bytes"])
    base, gen = make_base_payload(a.payload_size)
    schedule = build_schedule(a.mode, a.base_per_min, a.reps, a.increment, a.rep_seconds,
                              a.rate, a.count)
    uri = coap_uri(a.coap_host, a.coap_port, RES_SOURCE)
    ctx = await aiocoap.Context.create_client_context()
    ev(log, "READY", target=uri, total=len(schedule), payload_generator=gen)

    async def send(mid, body):
        try:
            req = aiocoap.Message(code=aiocoap.POST, uri=uri, payload=body)
            resp = await asyncio.wait_for(ctx.request(req).response, a.timeout)
            ev(log, "post_response", id=mid, code=str(resp.code), at=time.time())
        except Exception as e:
            ev(log, "post_error", logging.ERROR, id=mid, error=repr(e))

    t0 = time.time() + a.start_delay
    tasks = []
    for off, rep, seq in schedule:
        await asyncio.sleep(max(0.0, t0 + off - time.time()))
        msg = build_message(a.run_tag, "coap2mqtt", seq, rep, a.source, base, a.payload_size)
        msg["sent_ts"] = time.time()
        body = json.dumps(msg).encode()
        sent.write(msg["id"], seq, rep, f"{msg['sent_ts']:.6f}", msg["payload_sha256"], len(body))
        ev(log, "sent", id=msg["id"], rep=rep, sent_ts=msg["sent_ts"], bytes=len(body))
        tasks.append(asyncio.create_task(send(msg["id"], body)))
    await asyncio.gather(*tasks)
    sent.close()
    ev(log, "DONE", sent=len(tasks))


async def run_get(a):
    log = get_logger("coap-get-client", a.log_file)
    recv = CsvWriter(f"{a.out_dir}/received.csv",
                     ["id", "recv_ts", "payload_sha256", "integrity_ok", "via"])
    uri = coap_uri(a.coap_host, a.coap_port, RES_DEST)
    ctx = await aiocoap.Context.create_client_context()
    seen = set()
    ev(log, "READY", target=uri, interval=a.interval)
    while True:
        t = time.time()
        try:
            req = aiocoap.Message(code=aiocoap.GET, uri=uri)
            resp = await asyncio.wait_for(ctx.request(req).response, a.timeout)
            rx = time.time()
            if resp.code.is_successful() and resp.payload:
                d = json.loads(resp.payload)
                mid = d["id"]
                if mid not in seen:
                    seen.add(mid)
                    digest = sha256_text(d["payload"])
                    ok = int(digest == d.get("payload_sha256"))
                    recv.write(mid, f"{rx:.6f}", digest, ok, "|".join(d.get("via", [])))
                    ev(log, "received", id=mid, recv_ts=rx, integrity_ok=bool(ok))
        except Exception as e:
            ev(log, "get_error", logging.WARNING, error=repr(e))
        await asyncio.sleep(max(0.0, a.interval - (time.time() - t)))


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    pp = sub.add_parser("post")
    add_net_args(pp, mqtt=False)
    add_schedule_args(pp)
    pp.add_argument("--timeout", type=float, default=10.0)
    pg = sub.add_parser("get")
    add_net_args(pg, mqtt=False)
    pg.add_argument("--interval", type=float, default=0.1, help="interval polling GET (detik)")
    pg.add_argument("--timeout", type=float, default=5.0)
    pg.add_argument("--out-dir", required=True)
    pg.add_argument("--log-file", default=None)
    a = p.parse_args()
    fix_windows_loop()
    try:
        asyncio.run(run_post(a) if a.cmd == "post" else run_get(a))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()

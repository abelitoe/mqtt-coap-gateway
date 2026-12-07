"""CoAP server (UDP). Resource:
  POST/GET /dest    - tujuan arah MQTT -> CoAP (diisi conversion server)
  POST/GET /source  - sumber arah CoAP -> MQTT (diisi CoAP POST client)
  GET      /health  - cek kesiapan
Setiap resource hanya menyimpan data TERBARU, sehingga POST yang lebih cepat
daripada polling akan menimpa data lama (perilaku yang sama dengan artikel)."""
import argparse
import asyncio
import json
import time

import aiocoap
import aiocoap.resource as resource

from .common import (fix_windows_loop, CsvWriter, RES_DEST, RES_SOURCE, add_net_args, ev, get_logger,
                     validate_message)


class StoreResource(resource.Resource):
    def __init__(self, name, store_csv, log):
        super().__init__()
        self.name, self.store_csv, self.log = name, store_csv, log
        self.latest = None

    async def render_post(self, request):
        ts = time.time()
        raw = request.payload
        try:
            d = json.loads(raw)
            ok, why = validate_message(d)
        except Exception as e:  # JSON rusak
            d, ok, why = {}, False, f"JSON tidak valid: {e}"
        if not ok:
            ev(self.log, "post_rejected", resource=self.name, reason=why, bytes=len(raw))
            return aiocoap.Message(code=aiocoap.BAD_REQUEST, payload=why.encode())
        self.latest = raw
        self.store_csv.write(d["id"], self.name, f"{ts:.6f}", "2.04", len(raw))
        ev(self.log, "stored", resource=self.name, id=d["id"], bytes=len(raw), code="2.04")
        return aiocoap.Message(code=aiocoap.CHANGED)

    async def render_get(self, request):
        if self.latest is None:
            return aiocoap.Message(code=aiocoap.NOT_FOUND, payload=b"empty")
        return aiocoap.Message(code=aiocoap.CONTENT, payload=self.latest)


class Health(resource.Resource):
    async def render_get(self, request):
        return aiocoap.Message(code=aiocoap.CONTENT, payload=b"ok")


async def main_async(args):
    log = get_logger("coap-server", args.log_file)
    store_csv = CsvWriter(f"{args.out_dir}/coap_store.csv",
                          ["id", "resource", "store_ts", "code", "bytes"])
    root = resource.Site()
    root.add_resource([RES_DEST], StoreResource(RES_DEST, store_csv, log))
    root.add_resource([RES_SOURCE], StoreResource(RES_SOURCE, store_csv, log))
    root.add_resource(["health"], Health())
    await aiocoap.Context.create_server_context(root, bind=(args.coap_host, args.coap_port))
    ev(log, "READY", bind=f"{args.coap_host}:{args.coap_port}/udp",
       resources=[RES_DEST, RES_SOURCE, "health"])
    await asyncio.get_running_loop().create_future()   # jalan terus sampai di-terminate


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    add_net_args(p, mqtt=False)
    p.add_argument("--out-dir", required=True)
    p.add_argument("--log-file", default=None)
    fix_windows_loop()
    try:
        asyncio.run(main_async(p.parse_args()))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()

"""Uji logika conversion server dengan stub MQTT & CoAP (tanpa jaringan)."""
import asyncio
import json
import sys
import tempfile
import types
import unittest
from pathlib import Path


# ---- stub aiocoap ----------------------------------------------------------
class _Code:
    def __init__(self, s, ok):
        self.s, self.ok = s, ok

    def is_successful(self):
        return self.ok

    def __str__(self):
        return self.s

    def __eq__(self, o):
        return isinstance(o, _Code) and o.s == self.s

    def __hash__(self):
        return hash(self.s)


fake = types.ModuleType("aiocoap")
fake.POST, fake.GET = "POST", "GET"
fake.CHANGED, fake.CONTENT, fake.NOT_FOUND = _Code("2.04", True), _Code("2.05", True), _Code("4.04", False)


class _Msg:
    def __init__(self, code=None, uri=None, payload=b""):
        self.code, self.uri, self.payload = code, uri, payload


fake.Message = _Msg
sys.modules.setdefault("aiocoap", fake)
sys.modules.setdefault("aiocoap.resource", types.ModuleType("aiocoap.resource"))
from mcgw import conversion_server as cs  # noqa: E402
from mcgw.common import CsvWriter, build_message, get_logger  # noqa: E402


class FakeCoap:
    def __init__(self):
        self.dest, self.source = [], None

    def request(self, msg):
        fut = asyncio.get_event_loop().create_future()
        if msg.code == "POST":
            self.dest.append(msg.payload)
            fut.set_result(_Msg(fake.CHANGED))
        elif self.source is None:
            fut.set_result(_Msg(fake.NOT_FOUND, payload=b"empty"))
        else:
            fut.set_result(_Msg(fake.CONTENT, payload=self.source))
        return types.SimpleNamespace(response=fut)


class FakeMqtt:
    def __init__(self):
        self.published = []

    def publish(self, topic, body, qos=0):
        self.published.append((topic, body))
        return types.SimpleNamespace(wait_for_publish=lambda timeout=None: None,
                                     is_published=lambda: True)


def msg(seq, via=None):
    m = build_message("t", "x", seq, 1, "s", "A" * 300, 200)
    m["sent_ts"] = 1.0
    if via:
        m["via"] = via
    return m


class ConversionTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.coap, self.mqtt = FakeCoap(), FakeMqtt()
        self.csv = CsvWriter(Path(self.tmp) / "c.csv", cs.CONV_HEADER)

    def server(self):
        return cs.ConversionServer(asyncio.get_running_loop(), get_logger("t-conv"), self.csv,
                                   self.mqtt, self.coap, dest_uri="coap://x/dest",
                                   source_uri="coap://x/source")

    def rows(self):
        self.csv.close()
        return [l.split(",") for l in (Path(self.tmp) / "c.csv").read_text().splitlines()[1:]]

    async def test_mqtt_to_coap(self):
        s, m = self.server(), msg(1)
        await s.process_mqtt("sdt/mqtt2coap", json.dumps(m).encode(), 10.0)
        await s.process_mqtt("sdt/mqtt2coap", json.dumps(m).encode(), 10.1)       # duplikat
        await s.process_mqtt("sdt/mqtt2coap", json.dumps(msg(2, ["conversion-server"])).encode(), 10.2)  # loop
        await s.process_mqtt("sdt/mqtt2coap", b"{bukan json", 10.3)                # invalid
        self.assertEqual(len(self.coap.dest), 1)
        out = json.loads(self.coap.dest[0])
        self.assertEqual((out["id"], out["payload"]), (m["id"], m["payload"]))
        self.assertEqual(out["via"], ["conversion-server"])
        self.assertEqual([r[7] for r in self.rows()],
                         ["converted", "skip_duplicate", "skip_loop", "invalid"])

    async def test_coap_to_mqtt_dedup(self):
        s, m = self.server(), msg(5)
        await s.poll_once()                                   # kosong
        self.coap.source = json.dumps(m).encode()
        await s.poll_once()
        await s.poll_once()                                   # ID sama -> skip
        self.assertEqual(len(self.mqtt.published), 1)
        topic, body = self.mqtt.published[0]
        self.assertEqual(topic, "sdt/coap2mqtt")
        self.assertEqual(json.loads(body)["id"], m["id"])
        self.coap.source = json.dumps(msg(6)).encode()        # ID baru
        await s.poll_once()
        self.assertEqual(len(self.mqtt.published), 2)
        self.assertEqual([r[7] for r in self.rows()], ["converted", "converted"])

    async def test_no_republish_of_converted_message(self):
        s = self.server()
        self.coap.source = json.dumps(msg(9, ["conversion-server"])).encode()
        await s.poll_once()
        self.assertEqual(self.mqtt.published, [])


if __name__ == "__main__":
    unittest.main()

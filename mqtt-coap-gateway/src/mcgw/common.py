"""Utilitas bersama: konfigurasi jaringan, format pesan, validasi, jadwal kirim,
logging JSON terstruktur, dan penulis CSV yang aman antar-thread."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import os
import sys
import threading
from pathlib import Path

# --------------------------------------------------------------------------
# Konstanta protokol / alamat. Alamat dapat diubah lewat argumen atau env.
# --------------------------------------------------------------------------
TOPIC_M2C = "sdt/mqtt2coap"      # publisher -> broker -> conversion server
TOPIC_C2M = "sdt/coap2mqtt"      # conversion server -> broker -> subscriber
RES_DEST = "dest"                # resource CoAP tujuan arah MQTT -> CoAP
RES_SOURCE = "source"            # resource CoAP sumber arah CoAP -> MQTT
CONVERSION_MARK = "conversion-server"   # penanda anti-loop pada field `via`

REQUIRED_FIELDS = {
    "id": str, "sequence": int, "rep": int, "sent_ts": (int, float),
    "source": str, "direction": str, "payload": str,
    "payload_sha256": str, "via": list,
}


def add_net_args(p: argparse.ArgumentParser, mqtt: bool = True, coap: bool = True) -> None:
    if mqtt:
        p.add_argument("--mqtt-host", default=os.environ.get("MQTT_HOST", "127.0.0.1"))
        p.add_argument("--mqtt-port", type=int, default=int(os.environ.get("MQTT_PORT", 1883)))
    if coap:
        p.add_argument("--coap-host", default=os.environ.get("COAP_HOST", "127.0.0.1"))
        p.add_argument("--coap-port", type=int, default=int(os.environ.get("COAP_PORT", 5683)))


def fix_windows_loop() -> None:
    """aiocoap butuh add_reader() pada event loop; di Windows harus memakai SelectorEventLoop."""
    if sys.platform == "win32":
        import asyncio
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())


def coap_uri(host: str, port: int, resource: str) -> str:
    h = f"[{host}]" if ":" in host else host
    return f"coap://{h}:{port}/{resource}"


# --------------------------------------------------------------------------
# Logging JSON terstruktur: satu baris JSON per kejadian.
# --------------------------------------------------------------------------
class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        base = {"ts": round(record.created, 6), "level": record.levelname,
                "component": record.name, "event": record.getMessage()}
        base.update(getattr(record, "fields", {}))
        return json.dumps(base, ensure_ascii=False, default=str)


def get_logger(component: str, logfile: str | None = None, level: str = "INFO") -> logging.Logger:
    logger = logging.getLogger(component)
    logger.setLevel(level)
    logger.handlers.clear()
    logger.propagate = False
    fmt = JsonFormatter()
    sh = logging.StreamHandler(sys.stderr)
    sh.setFormatter(fmt)
    logger.addHandler(sh)
    if logfile:
        Path(logfile).parent.mkdir(parents=True, exist_ok=True)
        fh = logging.FileHandler(logfile, mode="w", encoding="utf-8")
        fh.setFormatter(fmt)
        logger.addHandler(fh)
    return logger


def ev(logger: logging.Logger, event: str, level: int = logging.INFO, **fields) -> None:
    logger.log(level, event, extra={"fields": fields})


# --------------------------------------------------------------------------
# CSV thread-safe, di-flush tiap baris agar data aman bila proses dihentikan.
# --------------------------------------------------------------------------
class CsvWriter:
    def __init__(self, path, header):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._f = open(path, "w", newline="", encoding="utf-8")
        self._w = csv.writer(self._f)
        self._lock = threading.Lock()
        self._w.writerow(header)
        self._f.flush()

    def write(self, *row) -> None:
        with self._lock:
            self._w.writerow(row)
            self._f.flush()

    def close(self) -> None:
        with self._lock:
            self._f.close()


# --------------------------------------------------------------------------
# Pesan uji
# --------------------------------------------------------------------------
def sha256_text(s: str) -> str:
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


def build_message(run_tag, direction, seq, rep, source, payload_base, payload_size) -> dict:
    """Pesan uji. ID unik; payload unik per pesan (ID di depan) agar tertukarnya
    pesan terdeteksi lewat hash. `sent_ts` diisi pemanggil tepat sebelum kirim."""
    mid = f"{run_tag}-{direction}-{seq:06d}"
    payload = (mid + "|" + payload_base)[:payload_size]
    return {"id": mid, "sequence": seq, "rep": rep, "sent_ts": 0.0, "source": source,
            "direction": direction, "payload": payload,
            "payload_sha256": sha256_text(payload), "via": []}


def validate_message(d) -> tuple:
    if not isinstance(d, dict):
        return False, "bukan objek JSON"
    for k, t in REQUIRED_FIELDS.items():
        if k not in d:
            return False, f"field '{k}' hilang"
        if isinstance(d[k], bool) or not isinstance(d[k], t):
            return False, f"tipe field '{k}' salah"
    if sha256_text(d["payload"]) != d["payload_sha256"]:
        return False, "hash payload tidak cocok"
    return True, "ok"


def build_schedule(mode, base_per_min=10, reps=10, increment=10,
                   rep_seconds=60.0, rate=10.0, count=200):
    """Daftar (offset_detik, rep, seq).

    ramp : pengulangan k (1..reps) mengirim base + increment*(k-1) pesan yang
           disebar merata dalam jendela `rep_seconds` (1 menit). Default 10,20,...,100.
    fixed: `count` pesan dengan laju `rate` pesan/detik (konfigurasi artikel).
    """
    items, seq = [], 0
    if mode == "ramp":
        for k in range(1, reps + 1):
            n = base_per_min + increment * (k - 1)
            for i in range(n):
                seq += 1
                items.append(((k - 1) * rep_seconds + i * rep_seconds / n, k, seq))
    elif mode == "fixed":
        for i in range(count):
            seq += 1
            items.append((i / rate, 1, seq))
    else:
        raise ValueError(f"mode tidak dikenal: {mode}")
    return items


def add_schedule_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--mode", choices=["ramp", "fixed"], default="ramp")
    p.add_argument("--base-per-min", type=int, default=10)
    p.add_argument("--reps", type=int, default=10)
    p.add_argument("--increment", type=int, default=10)
    p.add_argument("--rep-seconds", type=float, default=60.0)
    p.add_argument("--rate", type=float, default=10.0, help="pesan/detik (mode fixed)")
    p.add_argument("--count", type=int, default=200, help="jumlah pesan (mode fixed)")
    p.add_argument("--payload-size", type=int, default=1024, help="karakter payload")
    p.add_argument("--start-delay", type=float, default=2.0)
    p.add_argument("--run-tag", default="run")
    p.add_argument("--source", default="sender-1")
    p.add_argument("--out-dir", required=True)
    p.add_argument("--log-file", default=None)

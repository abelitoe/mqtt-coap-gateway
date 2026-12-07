"""Runner eksperimen otomatis.

Untuk tiap skenario runner menjalankan KOMPONEN SEBAGAI PROSES TERPISAH
(CoAP server, conversion server, penerima, pengirim), men-sampling CPU/memori
conversion server dengan psutil, mengumpulkan CSV, lalu memanggil analisis.

Prasyarat: MQTT broker sudah berjalan (docker compose up -d, atau --start-broker)."""
import argparse
import json
import math
import os
import platform
import re
import shutil
import socket
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

import psutil

from .analyze import analyze_run
from .common import build_schedule
from .monitor import ResourceSampler

SRC_DIR = str(Path(__file__).resolve().parents[1])
ROOT = Path(__file__).resolve().parents[2]

SCENARIOS = {
    "R1": dict(name="R1_mqtt2coap", direction="mqtt2coap", mode="ramp"),
    "R2": dict(name="R2_coap2mqtt", direction="coap2mqtt", mode="ramp"),
    "A1": dict(name="A1_mqtt2coap_10ps", direction="mqtt2coap", mode="fixed", rate=10),
    "A2": dict(name="A2_mqtt2coap_20ps", direction="mqtt2coap", mode="fixed", rate=20),
    "A3": dict(name="A3_coap2mqtt_10ps", direction="coap2mqtt", mode="fixed", rate=10),
    "A4": dict(name="A4_coap2mqtt_20ps", direction="coap2mqtt", mode="fixed", rate=20),
}


class Stack:
    """Kelola proses anak: start, tunggu READY, hentikan."""

    def __init__(self, logs: Path):
        self.logs, self.procs = logs, []
        logs.mkdir(parents=True, exist_ok=True)

    def start(self, name, module, *argv):
        env = dict(os.environ, PYTHONPATH=SRC_DIR + os.pathsep + os.environ.get("PYTHONPATH", ""),
                   PYTHONUNBUFFERED="1")
        err = open(self.logs / f"{name}.stderr.txt", "w")
        p = subprocess.Popen([sys.executable, "-m", f"mcgw.{module}", *map(str, argv)],
                             env=env, stdout=subprocess.DEVNULL, stderr=err)
        self.procs.append((name, p))
        print(f"  + {name:<18} pid={p.pid}")
        return p

    def wait_ready(self, name, proc, timeout=30.0):
        logf = self.logs / f"{name}.jsonl"
        end = time.time() + timeout
        while time.time() < end:
            if proc.poll() is not None:
                raise RuntimeError(f"{name} berhenti (exit {proc.returncode}); lihat "
                                   f"{self.logs / (name + '.stderr.txt')}")
            if logf.exists() and re.search(r'"event":\s*"READY"', logf.read_text(errors="ignore")):
                return
            time.sleep(0.2)
        raise RuntimeError(f"{name} tidak READY dalam {timeout}s")

    def stop_all(self):
        for name, p in reversed(self.procs):
            if p.poll() is None:
                p.terminate()
        for name, p in reversed(self.procs):
            try:
                p.wait(timeout=8)
            except subprocess.TimeoutExpired:
                p.kill()


def tcp_open(host, port, timeout=2.0):
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def run_scenario(key, a, run_dir: Path):
    sc = dict(SCENARIOS[key])
    sdir = run_dir / sc["name"]
    sdir.mkdir(parents=True, exist_ok=True)
    logs = sdir / "logs"
    d = sc["direction"]
    if sc["mode"] == "ramp":
        reps, rep_seconds, rate = a.reps, a.rep_seconds, None
    else:
        reps, rate = 1, sc["rate"]
        rep_seconds = a.count / rate + a.drain
    sched = build_schedule(sc["mode"], a.base_per_min, a.reps, a.increment, a.rep_seconds,
                           rate or 10, a.count)
    duration = max(o for o, _, _ in sched)
    print(f"\n=== {sc['name']}  pesan={len(sched)}  durasi kirim~{duration:.0f}s ===")

    net = ["--mqtt-host", a.mqtt_host, "--mqtt-port", a.mqtt_port,
           "--coap-host", a.coap_host, "--coap-port", a.coap_port]
    coap_net = ["--coap-host", a.coap_host, "--coap-port", a.coap_port]
    mqtt_net = ["--mqtt-host", a.mqtt_host, "--mqtt-port", a.mqtt_port]
    st = Stack(logs)
    sampler = None
    pcap = None
    try:
        if a.pcap_iface and shutil.which("tcpdump"):
            pcap = subprocess.Popen(["tcpdump", "-i", a.pcap_iface, "-w", str(sdir / "capture.pcap"),
                                     f"port {a.mqtt_port} or port {a.coap_port}"],
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        srv = st.start("coap-server", "coap_server", *coap_net, "--out-dir", sdir,
                       "--log-file", logs / "coap-server.jsonl")
        st.wait_ready("coap-server", srv)
        conv = st.start("conversion-server", "conversion_server", *net, "--out-dir", sdir,
                        "--poll-interval", a.poll_interval, "--workers", a.workers,
                        "--log-file", logs / "conversion-server.jsonl")
        st.wait_ready("conversion-server", conv)
        if d == "mqtt2coap":
            rcv = st.start("coap-get-client", "coap_client", "get", *coap_net, "--out-dir", sdir,
                           "--interval", a.get_interval, "--log-file", logs / "coap-get-client.jsonl")
            st.wait_ready("coap-get-client", rcv)
        else:
            rcv = st.start("mqtt-subscriber", "mqtt_subscriber", *mqtt_net, "--out-dir", sdir,
                           "--log-file", logs / "mqtt-subscriber.jsonl")
            st.wait_ready("mqtt-subscriber", rcv)

        sampler = ResourceSampler(conv.pid, str(sdir / "resources.csv"), a.sample_interval)
        sampler.start()

        common = ["--mode", sc["mode"], "--base-per-min", a.base_per_min, "--reps", a.reps,
                  "--increment", a.increment, "--rep-seconds", a.rep_seconds,
                  "--rate", rate or 10, "--count", a.count, "--payload-size", a.payload_size,
                  "--start-delay", a.start_delay, "--run-tag", run_dir.name.replace("_", "-"),
                  "--out-dir", sdir]
        if d == "mqtt2coap":
            snd = st.start("mqtt-publisher", "mqtt_publisher", *mqtt_net, *common,
                           "--source", "mqtt-publisher-1", "--log-file", logs / "mqtt-publisher.jsonl")
        else:
            snd = st.start("coap-post-client", "coap_client", "post", *coap_net, *common,
                           "--source", "coap-post-client-1", "--log-file", logs / "coap-post-client.jsonl")
        t_start = time.time()
        try:
            snd.wait(timeout=duration + a.start_delay + 180)
        except subprocess.TimeoutExpired:
            print("  ! pengirim melebihi batas waktu, dihentikan")
        print(f"  pengirim selesai ({time.time() - t_start:.0f}s); drain {a.drain}s ...")
        time.sleep(a.drain)
    finally:
        if sampler:
            sampler.stop()
        st.stop_all()
        if pcap:
            pcap.terminate()

    meta = dict(sc, reps=reps, rep_seconds=rep_seconds, base_per_min=a.base_per_min,
                increment=a.increment, count=len(sched), payload_size=a.payload_size,
                poll_interval=a.poll_interval, get_interval=a.get_interval, workers=a.workers,
                sample_interval=a.sample_interval, start_delay=a.start_delay, drain=a.drain,
                endpoints=dict(mqtt=f"{a.mqtt_host}:{a.mqtt_port}/tcp", coap=f"{a.coap_host}:{a.coap_port}/udp",
                               topic_in="sdt/mqtt2coap", topic_out="sdt/coap2mqtt"),
                finished_at=datetime.now().isoformat(timespec="seconds"))
    (sdir / "meta.json").write_text(json.dumps(meta, indent=2))


def environment_info(a):
    info = dict(platform=platform.platform(), machine=platform.machine(), python=sys.version.split()[0],
                cpu_logical=psutil.cpu_count(True), cpu_physical=psutil.cpu_count(False),
                ram_gb=round(psutil.virtual_memory().total / 2**30, 2), args=vars(a))
    for mod in ("paho", "aiocoap", "psutil", "pandas", "scapy"):
        try:
            m = __import__(mod)
            info[f"ver_{mod}"] = getattr(m, "__version__", "?")
        except Exception:
            info[f"ver_{mod}"] = None
    if shutil.which("mosquitto"):
        try:
            info["mosquitto"] = subprocess.run(["mosquitto", "-h"], capture_output=True, text=True
                                               ).stdout.splitlines()[0]
        except Exception:
            pass
    return info


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--scenarios", nargs="+", default=["R1", "R2"], choices=list(SCENARIOS))
    p.add_argument("--run-id", default=datetime.now().strftime("run_%Y%m%d_%H%M%S"))
    p.add_argument("--out", default=str(ROOT / "results"))
    p.add_argument("--reps", type=int, default=10)
    p.add_argument("--rep-seconds", type=float, default=60.0, help="durasi 1 pengulangan (default 60 s)")
    p.add_argument("--base-per-min", type=int, default=10)
    p.add_argument("--increment", type=int, default=10, help="tambahan paket per pengulangan")
    p.add_argument("--count", type=int, default=200, help="jumlah pesan skenario A*")
    p.add_argument("--payload-size", type=int, default=1024,
                   help="karakter payload (artikel: 204800 = 200 KB)")
    p.add_argument("--poll-interval", type=float, default=1.0)
    p.add_argument("--get-interval", type=float, default=0.1)
    p.add_argument("--workers", type=int, default=1)
    p.add_argument("--sample-interval", type=float, default=0.5)
    p.add_argument("--start-delay", type=float, default=2.0)
    p.add_argument("--drain", type=float, default=10.0, help="tunggu setelah pesan terakhir (s)")
    p.add_argument("--mqtt-host", default=os.environ.get("MQTT_HOST", "127.0.0.1"))
    p.add_argument("--mqtt-port", type=int, default=int(os.environ.get("MQTT_PORT", 1883)))
    p.add_argument("--coap-host", default=os.environ.get("COAP_HOST", "127.0.0.1"))
    p.add_argument("--coap-port", type=int, default=int(os.environ.get("COAP_PORT", 5683)))
    p.add_argument("--start-broker", action="store_true", help="jalankan `mosquitto` lokal")
    p.add_argument("--pcap-iface", default=None, help="mis. lo (butuh tcpdump + root)")
    a = p.parse_args()

    broker = None
    if a.start_broker and not tcp_open(a.mqtt_host, a.mqtt_port):
        if not shutil.which("mosquitto"):
            sys.exit("mosquitto tidak ditemukan; pakai `docker compose up -d`")
        broker = subprocess.Popen(["mosquitto", "-c", str(ROOT / "config" / "mosquitto.conf")],
                                  stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        time.sleep(1.5)
    if not tcp_open(a.mqtt_host, a.mqtt_port):
        sys.exit(f"MQTT broker tidak terjangkau di {a.mqtt_host}:{a.mqtt_port}. "
                 f"Jalankan `docker compose up -d` atau gunakan --start-broker.")

    run_dir = Path(a.out) / a.run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "environment.json").write_text(json.dumps(environment_info(a), indent=2, default=str))
    try:
        for key in a.scenarios:
            run_scenario(key, a, run_dir)
    finally:
        if broker:
            broker.terminate()
    analyze_run(run_dir)
    print(f"\nSelesai. Hasil: {run_dir}")


if __name__ == "__main__":
    main()

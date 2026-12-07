"""Sampler CPU & memori proses (psutil) -> resources.csv."""
import threading
import time

import psutil

from .common import CsvWriter


class ResourceSampler(threading.Thread):
    """Sampling proses `pid` tiap `interval` detik.

    cpu_percent      : % satu core (dapat >100 pada proses multi-thread)
    cpu_percent_norm : cpu_percent dibagi jumlah core logis (0-100% total mesin)
    rss_mb           : resident memory
    """

    def __init__(self, pid: int, out_csv: str, interval: float = 0.5):
        super().__init__(daemon=True)
        self.proc = psutil.Process(pid)
        self.interval = interval
        self.ncpu = psutil.cpu_count(logical=True) or 1
        self.csv = CsvWriter(out_csv, ["ts", "cpu_percent", "cpu_percent_norm", "rss_mb"])
        self._halt = threading.Event()

    def run(self):
        self.proc.cpu_percent(None)   # inisialisasi pembanding (nilai pertama selalu 0)
        while not self._halt.wait(self.interval):
            try:
                with self.proc.oneshot():
                    cpu = self.proc.cpu_percent(None)
                    rss = self.proc.memory_info().rss / (1024 * 1024)
            except psutil.Error:
                break
            self.csv.write(f"{time.time():.6f}", f"{cpu:.2f}", f"{cpu / self.ncpu:.2f}", f"{rss:.2f}")
        self.csv.close()

    def stop(self):
        self._halt.set()
        self.join(timeout=5)

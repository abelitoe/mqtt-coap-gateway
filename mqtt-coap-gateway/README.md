# Replikasi Conversion Server MQTT ⇄ CoAP (jaringan IP konvensional)

Replikasi gagasan Sumadi dkk. (TELKOMNIKA 2021) tanpa SDN: conversion server dua arah
antara MQTT dan CoAP, dengan eksperimen otomatis, logging terstruktur, sampling `psutil`,
CSV mentah/ringkasan, dan grafik.

## Arsitektur (6 peran, masing-masing proses terpisah)

| Komponen | Modul | Alamat default |
|---|---|---|
| MQTT broker | Mosquitto (`docker-compose.yml` / `--start-broker`) | `127.0.0.1:1883/tcp` |
| CoAP server | `mcgw.coap_server` | `127.0.0.1:5683/udp` (`/dest`, `/source`, `/health`) |
| Conversion server | `mcgw.conversion_server` | klien ke kedua alamat di atas |
| MQTT publisher | `mcgw.mqtt_publisher` | topik `sdt/mqtt2coap` |
| MQTT subscriber | `mcgw.mqtt_subscriber` | topik `sdt/coap2mqtt` |
| CoAP POST / GET client | `mcgw.coap_client post|get` | `/source` (POST), `/dest` (GET) |

```
MQTT→CoAP:  mqtt_publisher ─TCP→ broker ─TCP→ conversion(sub) ─UDP POST→ coap_server:/dest ←UDP GET─ coap_client get
CoAP→MQTT:  coap_client post ─UDP→ coap_server:/source ←UDP GET (tiap 1 s)─ conversion ─TCP→ broker ─TCP→ mqtt_subscriber
```

Agar berjalan di host/VM/container berbeda, ubah alamat lewat argumen (`--mqtt-host`, `--coap-host`, ...)
atau env `MQTT_HOST MQTT_PORT COAP_HOST COAP_PORT`. Untuk multi-host, sinkronkan jam (NTP/chrony),
karena delay dihitung dari timestamp antar-proses.

## Pesan uji (JSON)
`id` (unik: `<run>-<arah>-<seq>`), `sequence`, `rep`, `sent_ts` (epoch detik), `source`, `direction`,
`payload`, `payload_sha256`, `via`. ID dan payload **tidak berubah** selama konversi; hanya `via`
ditambah `conversion-server` (penanda anti-loop).

## Fitur kualitas kode
- Validasi struktur + hash payload di setiap titik (server CoAP, conversion, penerima).
- **Deduplikasi**: himpunan ID + `last_id` (polling CoAP, redelivery MQTT QoS 1).
- **Anti-loop**: pesan ber-`via=conversion-server` tidak dikonversi lagi; topik masuk ≠ topik keluar.
- Penanganan error (timeout CoAP, publish gagal, JSON rusak) dicatat sebagai `error`/`invalid`, worker tidak mati.
- Log JSON per kejadian di `<skenario>/logs/*.jsonl` (waktu kirim, terima, validasi, mulai/akhir translasi, keputusan publish/skip).

## Instalasi & menjalankan
```bash
python3 -m venv .venv && source .venv/bin/activate
make install
make broker            # docker compose up -d   (atau pasang mosquitto dan pakai --start-broker)
make test              # uji unit (tanpa jaringan)
make smoke             # uji cepat ±1 menit: 3 pengulangan x 6 detik
make experiment        # R1 + R2 penuh: 10 pengulangan x 60 s per arah (~22 menit total)
make article           # opsional: 200 pesan @10 & @20 pesan/detik (A1–A4)
python -m mcgw.runner --scenarios A1 A2 A3 A4 --payload-size 204800   # payload 200 KB seperti artikel
```
(`PYTHONPATH=src` sudah diatur di Makefile; tanpa make: `PYTHONPATH=src python -m mcgw.runner ...`.)
Bukti paket: `--pcap-iface lo` (butuh `tcpdump` + root) menyimpan `capture.pcap` per skenario;
atau jalankan manual `tcpdump -i lo 'port 1883 or port 5683' -w bukti.pcap`.

## Interpretasi matriks uji (PERLU DIKONFIRMASI KE DOSEN)
Dokumen tugas menulis "10 pesan per **menit**, 10 pengulangan, peningkatan 10x" pada matriks R1/R2,
tetapi bagian lain menyebut 10 dan 20 pesan per **detik**. Implementasi ini mendukung keduanya:

- **R1/R2 (ramp)**: 1 pengulangan = 1 menit. Pengulangan ke‑k mengirim `10 + 10·(k−1)` pesan
  (10, 20, …, 100; total 550 pesan/arah, 10 menit). Grafik/tabel per menit mengacu pada ini.
  Ubah dengan `--base-per-min --increment --reps --rep-seconds`.
- **A1–A4 (fixed)**: 200 pesan pada 10 dan 20 pesan/detik untuk pembandingan dengan artikel.
Jika dosen memaksudkan hal lain, cukup ubah parameter; tidak perlu mengubah kode.

## Keluaran (`results/<run-id>/`)
| Berkas | Isi |
|---|---|
| `environment.json` | spesifikasi mesin, versi pustaka, parameter (untuk pembahasan perbedaan dengan artikel) |
| `<skenario>/sent.csv, received.csv, conversion.csv, coap_store.csv, resources.csv` | **CSV mentah** tiap komponen |
| `<skenario>/raw_messages.csv` | satu baris per pesan: sent/conv/recv timestamp, delay, delivered |
| `<skenario>/lost_ids.txt`, `meta.json`, `logs/` | ID hilang, parameter, log JSON per komponen |
| `summary/summary_per_rep.csv` | per pengulangan: keberhasilan, loss, delay e2e/konversi (rerata, p95, maks), CPU & memori (rerata, p95, puncak) |
| `summary/summary_overall.csv` | ringkasan per skenario (pooled dan rerata-antar-pengulangan) |
| `summary/table_success.csv`, `table_loss.csv`, `tables.md` | tabel keberhasilan & loss (baris = pengulangan, + rerata) |
| `summary/graph_e2e_delay.png`, `graph_conversion_delay.png`, `graph_cpu.png` | **grafik wajib** per pengulangan |
| `summary/graph_memory.png`, `graph_success_loss.png`, `graph_cpu_timeseries.png` | grafik tambahan |
| `summary/article_comparison.csv` | (skenario A*) hasil Anda vs artikel |

Analisis ulang tanpa menjalankan eksperimen: `make analyze RUN=results/<run-id>`.

## Definisi metrik (sesuai tugas)
- Keberhasilan = N diterima di tujuan / N dikirim × 100%. "Diterima" = ID tiba **dan** hash payload sama dengan yang dikirim. Loss = 100 − keberhasilan.
- Delay konversi = `convert_end_ts − receive_ts` di conversion server (MQTT→CoAP: dari callback MQTT sampai respons CoAP POST; CoAP→MQTT: dari GET yang menemukan ID baru sampai publish dikonfirmasi broker). Mencakup waktu antre.
- Delay ujung‑ke‑ujung = `recv_ts` penerima − `sent_ts` pengirim. Penerima R1 = CoAP GET client (polling `/dest`, 0,1 s); penerima R2 = MQTT subscriber.
- CPU/memori: `psutil.Process(pid conversion server)`, sampling 0,5 s. `cpu_percent` dalam % satu core (bisa >100); `cpu_percent_norm` dibagi jumlah core.

## Catatan untuk pembahasan laporan
- **Loss CoAP→MQTT** muncul bila laju POST > 1 pesan/interval polling, karena `/source` hanya menyimpan data terbaru dan data lama tertimpa. Pada ramp 10→100 pesan/menit, loss mulai terlihat saat laju mendekati/melebihi 1 pesan/detik; coba `--poll-interval 0.2` sebagai eksperimen tambahan.
- **Delay CoAP→MQTT** didominasi interval polling (rerata ≈ ½ interval + waktu proses); **delay MQTT→CoAP** pada payload kecil hanya milidetik. Delay puluhan detik di artikel perlu dikaitkan dengan ukuran payload 200 KB, antrean, definisi timestamp, dan perangkat Raspberry Pi/ESP8266.
- Polling verifikasi R1 (0,1 s) menambah kuantisasi hingga ±0,1 s pada delay e2e R1; sebutkan sebagai keterbatasan.
- Payload default 1 KB (aman). Untuk 200 KB gunakan `--payload-size 204800` (CoAP memakai block-wise transfer otomatis oleh `aiocoap`), dan laporkan perubahan ukuran secara eksplisit.

## Struktur repositori
```
src/mcgw/  common.py payload.py coap_server.py conversion_server.py mqtt_publisher.py
           mqtt_subscriber.py coap_client.py monitor.py runner.py analyze.py
config/mosquitto.conf   docker-compose.yml   Makefile   requirements.txt
tests/     test_common.py test_conversion.py test_analyze.py
```

## Windows (Command Prompt)
```bat
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```
Broker: pasang Docker Desktop lalu `docker compose up -d`, **atau** pasang Mosquitto for Windows
(https://mosquitto.org/download/), tambahkan ke PATH, lalu tambahkan `--start-broker` pada perintah di bawah.
```bat
run.bat test
run.bat smoke
run.bat experiment
run.bat smoke --start-broker
```
Catatan: `--pcap-iface` (tcpdump) tidak tersedia di Windows; gunakan Wireshark pada adapter *Npcap Loopback*
dengan filter `tcp.port==1883 || udp.port==5683` untuk bukti paket. Jika firewall meminta izin untuk Python, izinkan.

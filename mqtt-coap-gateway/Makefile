PY ?= python3
export PYTHONPATH := src

install:
	$(PY) -m pip install -r requirements.txt

broker:
	docker compose up -d

test:
	$(PY) -m unittest discover -s tests -v

smoke:   ## uji cepat: tiap "menit" hanya 6 detik, 3 pengulangan
	$(PY) -m mcgw.runner --scenarios R1 R2 --reps 3 --rep-seconds 6 --run-id smoke

experiment:  ## matriks R1 & R2 sesuai tugas (10 menit per arah)
	$(PY) -m mcgw.runner --scenarios R1 R2

article:  ## replikasi konfigurasi artikel: 200 pesan, 10 & 20 pesan/detik
	$(PY) -m mcgw.runner --scenarios A1 A2 A3 A4

analyze:  ## ulangi analisis: make analyze RUN=results/<run-id>
	$(PY) -m mcgw.analyze $(RUN)

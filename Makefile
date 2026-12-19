PY := .venv/bin/python
export JAVA_HOME := $(shell /usr/libexec/java_home -v 17)
export SPARK_LOCAL_IP := 127.0.0.1
export PYSPARK_PYTHON := $(CURDIR)/$(PY)
export MPLCONFIGDIR := $(CURDIR)/.cache/mpl
.PHONY: setup download pilot test smoke
setup:
	python3.11 -m venv .venv
	$(PY) -m pip install -r requirements.txt -c requirements.lock
download:
	$(PY) src/download.py
smoke:
	$(PY) src/pilot.py --smoke
pilot: download
	$(PY) src/pilot.py
	$(PY) src/chart.py
test:
	$(PY) -m unittest discover -s tests -v

.PHONY: minio s3-smoke ingest etl down
.cache/image/minio: src/build.sh
	sh src/build.sh
minio: .cache/image/minio
	$(PY) src/init_minio.py
	docker compose up -d --build minio
s3-smoke: minio
	sh src/jars.sh
	$(PY) src/storage.py
ingest: s3-smoke
	$(PY) src/ingest.py
etl: ingest
	$(MAKE) process
.PHONY: process verify-year
process:
	$(PY) src/year.py
	$(MAKE) verify-year
verify-year:
	$(PY) src/check_year.py
down:
	docker compose down

.PHONY: train evaluate
train:
	$(PY) -u src/train.py
evaluate:
	$(PY) -u src/train.py --test
	$(PY) src/model_chart.py

.PHONY: verify-models
verify-models:
	$(PY) src/check_models.py

.PHONY: bench-prep benchmark bench-run dag
bench-prep:
	$(PY) -u src/bench.py prepare
benchmark: bench-prep
	$(MAKE) bench-run
bench-run:
	$(PY) -u src/bench.py 4
	$(PY) -u src/bench.py 2
	$(PY) -u src/bench.py 1
	$(PY) -u src/bench.py summary
	$(PY) src/bench_events.py
	$(PY) src/check_bench.py
	$(PY) src/bench_chart.py
dag:
	$(PY) -u src/dag.py

DASH := .venv-dashboard/bin/python
.PHONY: dashboard-setup dashboard-data dashboard
dashboard-setup:
	python3.11 -m venv .venv-dashboard
	$(DASH) -m pip install -r requirements-dashboard.txt
dashboard-data:
	$(PY) src/dashboard_data.py
	$(DASH) dashboard/geometry.py
dashboard:
	$(DASH) -m streamlit run dashboard/app.py --server.port 8501

.PHONY: dashboard-test
dashboard-test:
	$(DASH) dashboard/check.py

.PHONY: dashboard-package
dashboard-package:
	$(DASH) dashboard/package.py

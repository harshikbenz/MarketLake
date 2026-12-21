PYTHON ?= python3
export PYTHONPATH := src
export PYSPARK_PYTHON := $(shell $(PYTHON) -c "import sys; print(sys.executable)")
export SPARK_LOCAL_IP := 127.0.0.1

.PHONY: demo test check runtime
demo:
	$(PYTHON) -m marketlake.demo

test:
	$(PYTHON) -m unittest discover -s tests -v
	$(PYTHON) scripts/check_docs.py

check: test demo
	$(PYTHON) -m ruff check src tests scripts jobs
	$(PYTHON) -m mypy
	$(PYTHON) -m pytest -q

runtime:
	$(PYTHON) scripts/runtime_probe.py

.PHONY: generate inspect ingest integration
generate:
	$(PYTHON) -m marketlake.cli generate

inspect:
	$(PYTHON) -m marketlake.cli inspect

ingest:
	$(PYTHON) -m marketlake.cli run

integration:
	$(PYTHON) tests/delta_ingestion.py

.PHONY: audit-replay
audit-replay:
	$(PYTHON) scripts/replay_audit.py

.PHONY: gold-test publish snapshot health
gold-test:
	$(PYTHON) tests/gold_engine.py
	$(PYTHON) tests/publications.py

publish:
	$(PYTHON) -m marketlake.cli publish

snapshot:
	$(PYTHON) -m marketlake.cli snapshot --publication current

health:
	$(PYTHON) -m marketlake.cli health

.PHONY: cloud-plan
cloud-plan:
	$(PYTHON) scripts/cloud_smoke.py --dry-run

.PHONY: bridge-test
bridge-test: cloud-plan
	$(PYTHON) tests/bridge_engine.py

.PHONY: research-test public-fetch public-check reproduce
research-test:
	$(PYTHON) tests/research_sql.py
	$(PYTHON) tests/feature_sql.py

public-fetch:
	$(PYTHON) scripts/public_check.py --fetch

public-check:
	$(PYTHON) scripts/public_check.py

ifndef RUN_DIR
RUN_DIR := work/reproduction-$(shell date +%Y%m%d-%H%M%S)
endif
reproduce:
	$(PYTHON) scripts/reproduce.py "$(RUN_DIR)"

.PHONY: smoke-test
smoke-test:
	$(PYTHON) scripts/reproduce.py "$(RUN_DIR)" --smoke-only

.PHONY: recovery-demo
recovery-demo:
	$(PYTHON) scripts/recovery_demo.py "$(RUN_DIR)"

.PHONY: audit-local
audit-local:
	$(PYTHON) scripts/reproduce.py "$(RUN_DIR)/reproduction"
	$(PYTHON) scripts/recovery_demo.py "$(RUN_DIR)/demo"
	$(PYTHON) scripts/public_check.py --report "$(RUN_DIR)/public.json"
	$(PYTHON) scripts/audit_release.py "$(RUN_DIR)/reproduction" "$(RUN_DIR)/demo" "$(RUN_DIR)/public.json" > "$(RUN_DIR)/audit.json"
	cat "$(RUN_DIR)/audit.json"

.PHONY: cluster-check
WORKERS ?= 2
cluster-check:
	$(PYTHON) scripts/cluster_check.py "$(RUN_DIR)" --workers "$(WORKERS)"

.PHONY: pg-check
PG_SMOKE ?= work/standalone-two/smoke
PG_DEMO ?= work/phase7-demo
pg-check:
	$(PYTHON) scripts/pg_check.py "$(RUN_DIR)" "$(PG_SMOKE)" "$(PG_DEMO)"

.PHONY: airflow-check
airflow-check:
	$(PYTHON) scripts/compose_check.py "$(RUN_DIR)"

.PHONY: worker-loss scale-check
worker-loss:
	$(PYTHON) scripts/worker_loss.py "$(RUN_DIR)"

scale-check:
	$(PYTHON) scripts/scale_publish.py "$(RUN_DIR)/days"
	$(PYTHON) scripts/scale_query.py "$(RUN_DIR)/query1" "$(RUN_DIR)/days" --workers 1
	$(PYTHON) scripts/scale_query.py "$(RUN_DIR)/query2" "$(RUN_DIR)/days" --workers 2
	$(PYTHON) scripts/scale_query.py "$(RUN_DIR)/repeat2" "$(RUN_DIR)/days" --workers 2
	$(PYTHON) scripts/scale_query.py "$(RUN_DIR)/repeat1" "$(RUN_DIR)/days" --workers 1
	$(PYTHON) scripts/scale_report.py "$(RUN_DIR)"

.PHONY: verify-v1
verify-v1:
	$(MAKE) check research-test
	$(MAKE) cluster-check RUN_DIR="$(RUN_DIR)/standalone" WORKERS=2
	$(MAKE) worker-loss RUN_DIR="$(RUN_DIR)/loss"
	$(MAKE) recovery-demo RUN_DIR="$(RUN_DIR)/recovery"
	$(MAKE) pg-check RUN_DIR="$(RUN_DIR)/postgres" PG_SMOKE="$(RUN_DIR)/standalone/smoke" PG_DEMO="$(RUN_DIR)/recovery"
	$(PYTHON) scripts/verify_v1.py engine "$(RUN_DIR)"
	$(MAKE) airflow-check RUN_DIR="$(RUN_DIR)/airflow"
	$(PYTHON) scripts/verify_v1.py schedule "$(RUN_DIR)"

.PHONY: spot-test spot-study spot-daily
spot-test:
	PYTHONPATH=src:scripts $(PYTHON) tests/spot_engine.py

spot-study:
	$(PYTHON) scripts/spot.py --study --fetch

spot-daily:
	$(PYTHON) scripts/spot_daily.py --symbols BTCUSDT ETHUSDT SOLUSDT

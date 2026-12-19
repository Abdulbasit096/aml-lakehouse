# Needs uv (https://docs.astral.sh/uv/) and a Java 17 JDK.
SHELL := /bin/bash
KAGGLE = set -a; . ./.env; set +a; uv run kaggle datasets download
AMLWORLD = ealtman2019/ibm-transactions-for-anti-money-laundering-aml
SAMLD = berkanoztas/synthetic-transaction-monitoring-dataset-aml

.PHONY: setup download download-amlworld download-medium download-samld bronze profile silver features train test

setup:
	uv python install 3.11
	uv sync
ifeq ($(shell uname),Darwin)
	@# XGBoost's macOS wheel needs libomp.dylib. Point it at the copy inside the scikit-learn wheel.
	@X=.venv/lib/python3.11/site-packages/xgboost/lib/libxgboost.dylib; \
	otool -l $$X | grep -q sklearn/.dylibs || { \
	install_name_tool -add_rpath @loader_path/../../sklearn/.dylibs $$X && codesign -f -s - $$X; }
endif

download: download-amlworld download-samld

# Single files only: the full AMLworld bundle is over 40 GB.
download-amlworld:
	mkdir -p data/raw/amlworld
	$(KAGGLE) $(AMLWORLD) -f HI-Small_Trans.csv -p data/raw/amlworld
	$(KAGGLE) $(AMLWORLD) -f HI-Small_Patterns.txt -p data/raw/amlworld
	cd data/raw/amlworld && for z in *.zip; do [ -e "$$z" ] && unzip -o "$$z" && rm "$$z"; done; true

# Stretch goal, 3.0 GB. Not part of `make download`.
download-medium:
	mkdir -p data/raw/amlworld_medium
	$(KAGGLE) $(AMLWORLD) -f HI-Medium_Trans.csv -p data/raw/amlworld_medium
	cd data/raw/amlworld_medium && for z in *.zip; do [ -e "$$z" ] && unzip -o "$$z" && rm "$$z"; done; true

download-samld:
	mkdir -p data/raw/samld
	$(KAGGLE) $(SAMLD) -p data/raw/samld --unzip

bronze:
	uv run python -m aml.ingest.bronze

test:
	uv run pytest -q

profile:
	uv run python -m aml.ingest.profile

silver:
	uv run python -m aml.clean.silver

features:
	uv run python -m aml.features.build

train:
	uv run python -m aml.models.train
	uv run python -m aml.models.train --ablation
	uv run python -m aml.models.report

# --- Serving ---
JAVA_HOME ?= $(shell /usr/libexec/java_home -v 17 2>/dev/null)
export JAVA_HOME
DERBY = jdbc:derby:;databaseName=$(CURDIR)/data/metastore;create=true
# Already downloaded by any earlier Spark run. SQL sessions only see Delta if it is on the main classpath.
DELTA_JARS = $(HOME)/.ivy2/jars/io.delta_delta-spark_2.12-3.3.3.jar:$(HOME)/.ivy2/jars/io.delta_delta-storage-3.3.3.jar
STORAGE ?= $(or $(STORAGE_ROOT),$(CURDIR)/data/delta)
SOURCE ?= samld

.PHONY: score catalog serve-env services thrift dashboard stream replay

score:
	uv run python -m aml.serve.score

catalog:
	uv run python -m aml.serve.catalog

serve-env:
	@touch .env; for k in SUPERSET_ADMIN_PASSWORD SUPERSET_SECRET_KEY; do \
	grep -q "^$$k=." .env || { [ -z "$$(tail -c1 .env)" ] || echo >> .env; echo "$$k=$$(openssl rand -hex 24)" >> .env; echo "$$k added to .env"; }; done

services: serve-env
	docker compose up -d --build

# Runs until stopped. Stop it before `make catalog`: the metastore allows one process at a time.
thrift:
	uv run spark-submit --class org.apache.spark.sql.hive.thriftserver.HiveThriftServer2 --name aml-thrift \
	--master 'local[4]' --driver-memory 2g --driver-class-path '$(DELTA_JARS)' \
	--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
	--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
	--conf spark.sql.session.timeZone=UTC --conf spark.sql.shuffle.partitions=8 --conf spark.ui.enabled=false \
	--conf spark.driver.host=127.0.0.1 --conf spark.driver.bindAddress=127.0.0.1 \
	--conf "spark.hadoop.javax.jdo.option.ConnectionURL=$(DERBY)" --conf "spark.sql.warehouse.dir=$(STORAGE)/warehouse" \
	--conf spark.hadoop.hive.server2.thrift.bind.host=127.0.0.1 --conf spark.hadoop.hive.server2.thrift.port=10000 \
	spark-internal

dashboard:
	set -a; . ./.env; set +a; uv run python -m aml.serve.dashboard

# DAYS=3 replays only the first days of the test period.
replay:
	uv run python -m aml.serve.producer --source $(SOURCE) $(if $(DAYS),--days $(DAYS))

stream:
	uv run python -m aml.serve.stream --source $(SOURCE)

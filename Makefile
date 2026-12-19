# Needs uv (https://docs.astral.sh/uv/) and a Java 17 JDK.
SHELL := /bin/bash
KAGGLE = set -a; . ./.env; set +a; uv run kaggle datasets download
AMLWORLD = ealtman2019/ibm-transactions-for-anti-money-laundering-aml
SAMLD = berkanoztas/synthetic-transaction-monitoring-dataset-aml

.PHONY: setup download download-amlworld download-samld bronze profile silver features train test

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

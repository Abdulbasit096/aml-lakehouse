# AML Lakehouse

Graph-based anti-money laundering transaction monitoring on Spark and Delta Lake. This is our course project for Fundamentals of Big Data Analytics at KSBL. The report is in `docs/report`, the results are in `docs/results.md`, the proposal is in `docs/proposal.txt` and progress is in `docs/PROGRESS.md`.

## Setup

You need [uv](https://docs.astral.sh/uv/), `make`, `unzip` and a Java 17 JDK. Python 3.11 is installed by `make setup`. On Linux or WSL2, `JAVA_HOME` must point to Java 17.

1. Copy `.env.example` to `.env` and add a Kaggle API token.
2. Run `make setup`, `make download`, `make bronze`, `make silver`, `make features`, `make train` and `make test`. `make profile` prints the data profile.

The first Spark run downloads the Delta and GraphFrames jars, so it needs the internet. Set `SPARK_DRIVER_MEMORY` (default `6g`), `SPARK_MASTER` (default `local[6]`) or `STORAGE_ROOT` as shell variables to change them.

## Alerts, SQL and dashboard

These steps need Docker Desktop. Run them after `make train`.

1. `make score` scores the test period and creates the alerts.
2. `make catalog`, then `make thrift` in its own terminal, opens SQL access on port 10000.
3. `make services` starts Kafka and Superset. It writes a random Superset password to `.env`.
4. `make dashboard` builds the dashboard and prints its address. The user name is `admin`.
5. `make replay SOURCE=samld DAYS=3`, then `make stream SOURCE=samld`, sends test payments through Kafka, scores them and compares the scores with the batch run.

Stop `make thrift` before running `make catalog` again. `docker compose stop` stops the services. On a laptop, keep the lid open during long runs.

## Data

Both datasets are public and synthetic. They are never committed.

- IBM AMLworld HI-Small, from Kaggle. Its timestamps carry no time zone, so I treat them as UTC.
- SAML-D by Berkan Oztas, from Kaggle, licensed CC BY-NC-SA 4.0. I treat its timestamps as UTC too. Its authors do not state the unit of the amounts, so I treat them as UK pounds.

Exchange rates and the high-risk country list are in `reference/`, with their sources.

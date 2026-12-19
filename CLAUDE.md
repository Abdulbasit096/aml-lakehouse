# AML Lakehouse: build brief for Claude Code

Owner: Abdul Basit (B040923000032), KSBL, Fundamentals of Big Data Analytics. This repo is the implementation of the approved proposal "Graph-Based Anti-Money Laundering Transaction Monitoring on a Big Data Lakehouse" (full text in `docs/proposal.txt`, the submitted 12 page version). Where this file and the proposal disagree, this file wins, because it records decisions made after the proposal was written.

## What we are building
A Spark + Delta Lake pipeline (bronze, silver, gold) that ingests two public synthetic AML datasets, builds transaction and graph features, compares three detectors, and serves scored alerts with explanations.

Compare, on the same chronological test period:
1. Fixed rules (baseline).
2. Gradient-boosted trees on transaction features only.
3. Gradient-boosted trees on transaction + graph features. This is the central comparison.
4. Optional: one GNN on the same split, only after 1 to 3 are finished.

Report: minority-class F1, false-positive rate, precision at a fixed daily alert count, pipeline runtime. Never report plain accuracy.

## Hard constraints
- One developer machine, 16 GB RAM, no cluster. Windows 11 with WSL2 Ubuntu (preferred), or macOS Intel 16 GB. Cap Docker/WSL memory at about 10 GB.
- Everything runs locally and offline after the data download. No cloud services, no paid APIs.
- Data is public and synthetic. Never commit raw data, Kaggle tokens or `.env` files. `data/` and `.env` are in `.gitignore`.
- Python 3.11, Java 17, Spark 3.5.x, Delta Lake 3.x (the release built for Spark 3.5), GraphFrames for Spark 3.5 (Maven `io.graphframes:graphframes-spark3_2.12`, Python `graphframes-py`). Pin exact versions in `pyproject.toml` / `docker-compose.yml` at setup time and check compatibility before writing any code. Do not assume the versions above exist; look them up.

## Decisions already made (do not re-ask)
| Topic | Decision |
|---|---|
| Datasets | IBM AMLworld **HI-Small** first (about 5.08M transactions, about 515k accounts, about 0.1% illicit, 10 days). SAML-D (about 9.5M rows) second. **HI-Medium (about 31.9M) is a stretch goal**, only after everything works on HI-Small. |
| Source | Kaggle: `ealtman2019/ibm-transactions-for-anti-money-laundering-aml` and the SAML-D dataset by Berkan Oztas. Download with the Kaggle CLI using a token the user provides. Verify slugs and file names before scripting. |
| Split | Chronological 60 / 20 / 20 (train / validation / test) by timestamp, per dataset. Never random. AMLworld HI-Small spans only 10 days, so splits are by day boundary or timestamp quantile, not by month. |
| Imbalance | Class weights (`scale_pos_weight`). No oversampling. Test set keeps its true distribution. |
| Leakage rule | Every feature for a transaction at time t uses only transactions with timestamp < t. For PageRank and connected components, compute **daily snapshots** from edges up to the end of the previous day, then join by day. Never compute them once over the full graph. |
| Cycles | Time-respecting 2, 3 and 4 hop cycles found with bounded Spark SQL self-joins (edge order by timestamp, window of 1 day, cap on hub degree). Do not use GraphFrames motif finding for cycles on millions of edges. |
| Models | XGBoost is the primary model (train on gold features read into pandas/Parquet). Spark MLlib GBT is optional. SHAP TreeExplainer on the alerts only, not on all rows. |
| Alert budget | Report precision at K = 100, 500 and 1000 alerts per day. |
| Rule baseline | Three fixed rules with thresholds tuned on the training split only: (a) amount above a USD threshold, (b) more than N transactions from one account in 24 hours, (c) cross-currency or high-risk-location flag where the source has the field. |
| Storage | Iteration 1 writes Delta to a local path set by `STORAGE_ROOT`. MinIO (S3 API) is added afterwards behind the same config, no code changes outside the config. |
| Time zone | AMLworld timestamps carry no zone. Treat them as UTC and say so in the README. |
| Account key | `bank_id + "_" + account_id`, plus a `source` column so accounts from the two datasets never join. |

## Open items (ask the user, do not guess)
- Deliverables: a written report and the code repository (confirmed 2026-12-19). The due date is still unknown: ask.
- ~~Graph features for streamed transactions~~: previous day's PageRank and component snapshot, plus live counts, counterparties and cycles (confirmed 2026-12-19).
- ~~Alone or group~~: group of two (confirmed 2026-12-19).
- ~~Exchange rates~~: implied by AMLworld's own cross-currency payments; SAML-D amounts treated as GBP (confirmed 2026-12-19).

## Iterations and acceptance checks
Work in order. Do not start the next iteration until the current checks pass. After each one, commit and update `docs/PROGRESS.md` with what ran, what the numbers were, and what failed.

1. **Foundation.** Repo, environment, Spark session with Delta and GraphFrames loading. Download both datasets to `data/raw/`. Bronze tables with explicit schemas. Profile: row counts, null rates, label rate, date range. Check: bronze row counts equal the source file line counts minus header; label rate printed for each dataset.
2. **Silver and features.** Cleaning with quarantine table for rows that fail checks, exact-duplicate removal by row hash, common transaction schema, account and date dimensions, USD conversion, log amount. Then window features (1 hour, 1 day, 7 days; the data is only 10 days long, so say so), then graph features under the leakage rule. Check: row counts reconcile (silver + quarantine = bronze minus duplicates), a unit test proves a feature never reads a later transaction (shuffle the future and the feature must not change).
3. **Models.** Rules, XGBoost without graph features, XGBoost with graph features. Same split, same metrics. MLflow logging. Check: results table for both datasets saved to `docs/results.md`, with a plain statement of how much the graph features add and whether that is larger than the run-to-run spread (run at least 3 seeds).
4. **Serving.** Scores and alerts as Delta tables, SQL access through the Spark Thrift server, a Superset dashboard with alerts per day and top SHAP factors per alert, a Kafka producer that replays the test split in time order, and a Structured Streaming job that scores it. Decide with the user how graph features are produced for streamed transactions (precomputed daily snapshot versus incremental) before writing this part, because the proposal does not say.
5. **Stretch.** HI-Medium, a GNN (PyTorch Geometric, 6 GB GPU), Airflow scheduling.

## Repo layout
```
aml-lakehouse/
  CLAUDE.md  README.md  pyproject.toml  Makefile  docker-compose.yml  .env.example
  conf/            # storage paths, thresholds, versions
  reference/       # exchange rates, high-risk country list
  src/aml/         # ingest/, clean/, features/, models/, serve/, common/
  tests/           # pytest, tiny fixture data (a few hundred rows)
  notebooks/       # exploration only, nothing the pipeline depends on
  docs/            # proposal.txt, PROGRESS.md, results.md
  data/            # git-ignored: raw/, delta/
```
`make setup`, `make download`, `make bronze`, `make silver`, `make features`, `make train`, `make test` should each work from a clean checkout.

## Working rules
- Run the smallest thing that proves the step works (a 100k-row sample) before the full run. Print timings.
- Every number you quote in `docs/` comes from a command you ran. If a run failed or was skipped, say so. Never fill a result in from expectation.
- Prefer boring and reproducible: fixed seeds, pinned versions, explicit schemas.
- Tell the user before downloading anything over 1 GB, installing system packages, or changing Docker memory settings.
- Text that will be submitted (README, report parts) is written in the user's first-person voice, in plain sentences, with no em dashes.

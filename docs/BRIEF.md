# Project brief

Last updated: 2026-12-19, at submission.

This is the overview of the whole project. The step-by-step log is in `PROGRESS.md`, and the full model results are in `results.md`.

Status words used below:

- **Working**: it has run on the full data and its checks passed.
- **Written**: the code exists, but it has not run on real data yet.
- **Planned**: not started.

## 1. What the project does

A bank has far more payments than its analysts can review. This project ranks payments by how likely they are to be money laundering, and asks one main question: **does knowing how accounts are connected make that ranking better?**

To answer it, three detectors are compared on the same later period of data:

1. Fixed rules, such as "flag payments above a set amount".
2. A machine learning model that sees only the payment and the sender's own history.
3. The same kind of model that also sees the network around both accounts.

The difference between 2 and 3 is the central result.

## 2. Where it stands

| Iteration | Content | Status |
|---|---|---|
| 1. Foundation | Environment, download, bronze tables, data profile | Working |
| 2. Silver and features | Cleaning, window features, graph features, leakage tests | Working |
| 3. Models | Rules, XGBoost with and without graph features | Working |
| 4. Serving | Scores, alerts, SQL access, dashboard, streaming | Working |
| 5. Stretch | GNN, HI-Medium, Airflow | Stopped early for the deadline: GNN written but not trained, HI-Medium downloaded but not processed, Airflow not started |

## 3. How it works

```
 Kaggle CSV files
        |
        v
 BRONZE   raw rows, unchanged, every field kept as text
        |
        v
 SILVER   checked, de-duplicated, US dollars, one format for both datasets
        |        (failed rows go to a quarantine table with the reason)
        v
 GOLD     features for every payment: its own details, history, network position
        |
        +--> rules and XGBoost training --> MLflow (runs and registered model)
        |                                        |
        |                                        v
        |                        scores, daily alerts, reasons for each alert
        |                                        |
        |                                        v
        |                         Spark Thrift (SQL) --> Superset dashboard
        |
        +--> Kafka replay of the test period --> streaming scorer (same model)
```

1. **Bronze** copies each CSV into a Delta table without changing it. The row count must equal the number of lines in the file.
2. **Silver** removes exact duplicates, sends invalid rows to quarantine, converts amounts to US dollars, and puts both datasets into one schema. Bronze minus duplicates must equal silver plus quarantine, or the run stops.
3. **Gold** adds the features in section 6.
4. **Training** splits the payments by time: the first 60% to train, the next 20% to choose settings, and the last 20% to test.
5. **Scoring** gives every test payment a score. Each day's 100 highest become alerts, and each alert lists the five features that raised its score most.
6. **Streaming** replays the test payments through Kafka in time order, scores them as they arrive, and compares the scores with the batch scores.

### The rule that keeps the results honest

A feature may only use payments made **strictly before** the one being scored. Without this, the model would be reading the future and the results would be worthless. PageRank and connected components use the network as it stood at the end of the previous day. Automated tests check the rule by removing all later payments and confirming that nothing changes. The tests were also shown to fail when a leak was planted on purpose.

## 4. Datasets

Both are public and synthetic. No real customer data is used.

| | AMLworld HI-Small | SAML-D | AMLworld HI-Medium |
|---|---|---|---|
| Made by | IBM | Berkan Oztas and co-authors | IBM |
| Payments | 5,078,345 | 9,504,852 | 31,898,238 lines in the file |
| Illicit | 5,177 (0.102%) | 9,873 (0.104%) | Not checked yet |
| Accounts | 515,088 | 855,460 | Not checked yet |
| Dates | 1 to 18 Sept 2022 | 7 Oct 2022 to 23 Aug 2023 | Not checked yet |
| Special fields | Banks, 15 currencies | Locations, laundering pattern | As HI-Small |
| Status | Working | Working | Downloaded, not processed |

Things to know about them:

- **HI-Small has an artificial ending.** Sept 11 to 18 holds only 1,108 payments, and 59% are illicit. They are left out of training and testing and scored separately, because they would inflate the results.
- **SAML-D amounts are assumed to be UK pounds.** The authors do not state the unit, but typical amounts are about the same size for every currency name.
- **Exchange rates** come from AMLworld's own cross-currency payments. They are in `reference/exchange_rates.csv`.
- **High-risk locations** are Mexico, Turkey, Morocco and the UAE, as named by the SAML-D authors. They are in `reference/high_risk_locations.csv`.

## 5. Components

### Installed and in use

| Component | Version | What it does here | Status |
|---|---|---|---|
| Python | 3.11 | Language for the whole project | Working |
| uv | 0.14.0 | Installs the exact package versions in `uv.lock` | Working |
| Java (Temurin) | 17.0.21.1 | Needed by Spark | Working |
| Apache Spark (PySpark) | 3.5.8 | Loads, cleans and joins the data, and computes the history features | Working |
| Delta Lake | 3.3.3 | Table format: Parquet files with transactions and version history | Working |
| GraphFrames | 0.12.3 | Reference version of PageRank and components, used in tests | Working |
| SciPy, NumPy | 1.14.1, 1.26.4 | Daily PageRank and components | Working |
| pandas, PyArrow | 2.2.3, 17.0.0 | Move data between Spark and Python | Working |
| XGBoost | 2.1.4 | The machine learning models, and the reasons behind each alert | Working |
| scikit-learn | 1.5.2 | Metric calculations | Working |
| MLflow | 3.18.2 | Records each training run, and stores the model used for scoring | Working |
| pytest | 8.4.2 | Automated tests | Working |
| Kaggle CLI | 2.2.5 | Downloads the datasets | Working |
| kafka-python | 3.0.13 | Sends the replayed payments to Kafka | Working |
| Docker Desktop | Engine 29.8.0 | Runs Kafka and Superset | Working |
| Apache Kafka | 3.9.2 | Carries the replayed payments | Working |
| Spark Structured Streaming | Part of Spark | Reads Kafka and scores payments | Working |
| Spark Thrift server | Part of Spark | Lets SQL tools query the tables | Working |
| Apache Superset | 6.1.0 | Dashboard of alerts and their reasons | Working |

### Not finished

| Component | Purpose | Status |
|---|---|---|
| PyTorch 2.2.2, PyTorch Geometric 2.8.1 | Graph neural network | Installed, model written and tested, not trained |
| Apache Airflow | Runs the daily batch on a schedule | Not started |
| MinIO | S3-style storage in place of local folders | In the proposal, not scheduled |

## 6. Features

The transaction model uses the first group. The graph model uses both.

| Group | Features |
|---|---|
| Transaction | Amount, hour, payment type, currencies, locations, flags for cross-currency, cross-border, high-risk location and self transfers, the sender's payment count and total over 1 hour, 1 day and 7 days, time since the sender last paid, amount against the sender's usual amount |
| Graph | For both accounts: payments in and out, amount received, number of different senders and recipients over 1 day and 7 days, PageRank, size of the connected group. For the pair: whether they were already connected, and whether the payment closes a loop of 2, 3 or 4 payments |

A feature that never changes in a dataset is dropped. On HI-Small that leaves 16 transaction features, and 44 with the graph features added.

## 7. Models

| Model | How it works |
|---|---|
| Fixed rules | Three rules: large amount, many payments from one sender in 24 hours, and cross-currency or high-risk location. The limits are tuned on the training period only |
| XGBoost, transaction features | Many small decision trees built one after another, each correcting the last |
| XGBoost, transaction and graph features | The same method with the same tuning options and the network features added |
| XGBoost, graph features without PageRank and components | An extra check, added because SAML-D has a pattern that makes those features unrealistically strong (see section 12) |
| Graph neural network | Written, not trained |

Illicit payments are about 1 in 1,000, so the models give them extra weight in training. Each XGBoost model is trained five times with different random seeds, to show how much results vary by chance.

Plain accuracy is never reported, because calling every payment legitimate would score about 99.9%. These are reported instead:

- **F1**: balance between catching illicit payments and not raising false alarms.
- **False-positive rate**: share of legitimate payments wrongly flagged.
- **PR-AUC**: ranking quality across all alert thresholds.
- **Precision at 100, 500 and 1,000 alerts per day**: share of alerts that are truly illicit when analysts can only review that many.

### Results

These are averages over 5 seeds on the test period. The full tables are in `results.md`.

| | Fixed rules | Transaction features | Graph features added |
|---|---|---|---|
| HI-Small F1 | 0.004 | 0.215 | 0.406 |
| HI-Small precision at 100 alerts per day | 0.000 | 0.329 | 0.758 |
| SAML-D F1 | 0.007 | 0.398 | 0.985 |
| SAML-D precision at 100 alerts per day (maximum 0.325) | 0.007 | 0.170 | 0.324 |

Graph features help on both datasets, by much more than the differences between seeds. HI-Small is the fair evidence. The SAML-D result is inflated by a pattern in that dataset, explained in section 12.

### Alerts and streaming

| | HI-Small | SAML-D |
|---|---|---|
| Alerts in the test period | 300 | 6,600 |
| Illicit among them | 235 (78%) | 2,140 (32%, the most possible is 32.5%) |
| Payments scored through Kafka | 152,957 | 70,055 |
| Streamed scores that differ from batch | 0 | 0 |

The dashboard is shown in `images/dashboard.jpg`.

## 8. Tables

| Layer | Table | Content | Status |
|---|---|---|---|
| Bronze | `amlworld_hi_small`, `samld` | Raw rows | Working |
| Silver | `transactions` | Clean payments from both datasets | Working |
| Silver | `quarantine` | Rejected rows with the reason (currently empty) | Working |
| Silver | `dim_account`, `dim_date` | Accounts and dates | Working |
| Gold | `features` | All features, one row per payment | Working |
| Gold | `scores` | Model score for every test payment | Working |
| Gold | `alerts`, `alert_factors` | Daily top 100 and the reasons for each | Working |
| Gold | `stream_scores` | Scores from the streaming job | Working |

The `source` column keeps the two datasets apart, so their accounts never mix.

## 9. How to run it

Copy `.env.example` to `.env` and add a Kaggle token first. `README.md` has the setup details.

| Command | What it does | Time on this Mac |
|---|---|---|
| `make setup` | Installs Python packages | Under a minute when already downloaded |
| `make download` | Downloads HI-Small and SAML-D | About 2 minutes |
| `make bronze` | Builds the bronze tables | About 1 minute |
| `make profile` | Prints the data profile | About 1.5 minutes |
| `make silver` | Builds the silver tables | About 5.5 minutes |
| `make features` | Builds the gold features | About 15 minutes |
| `make train` | Trains and compares the models | About 3 hours, plus the extra check |
| `make test` | Runs the automated tests | Not timed as a whole yet |
| `make score` | Scores the test period and creates alerts | About 5 minutes |
| `make catalog`, `make thrift` | Registers the tables and opens SQL access | About 1 minute |
| `make services`, `make dashboard` | Starts Kafka and Superset, then builds the dashboard | About 3 minutes the first time |
| `make replay`, `make stream` | Sends test payments to Kafka, then scores them | About 5 minutes for 3 SAML-D days |
| `make download-medium` | Downloads HI-Medium (3.0 GB) | About 11 minutes |

## 10. Where things are

| Folder | Content |
|---|---|
| `src/aml/ingest` | Bronze loading and profiling |
| `src/aml/clean` | Exchange rates and the silver layer |
| `src/aml/features` | History, network and loop features |
| `src/aml/models` | Data split, rules, training, metrics, report |
| `src/aml/serve` | Scoring, alerts, SQL tables, streaming, dashboard |
| `src/aml/common` | Spark settings and storage paths |
| `tests` | Automated tests |
| `reference` | Exchange rates and high-risk locations |
| `docs/report` | The written report and its figures |
| `docker`, `docker-compose.yml` | Kafka and Superset |
| `data` | Raw files, tables and models. Never committed |

## 11. Differences from the proposal

| Proposal | What was done | Why |
|---|---|---|
| PageRank and components in GraphFrames | Computed in SciPy, with a test that both give the same values | One GraphFrames snapshot took 67 seconds, and SAML-D needs one for each of 321 days |
| External exchange-rate table | Rates taken from AMLworld itself | The dataset uses one nearly constant rate per currency |
| SHAP library | XGBoost's built-in SHAP calculation | Avoids another package |
| MinIO storage | Local folders | Not scheduled yet |

## 12. Known limits

- **SAML-D is too easy for the graph model.** Its normal payments almost never connect two separate groups of accounts, but its illicit ones often do. One rule based on this finds 65% of illicit test payments with 98% precision. This comes from how the data was generated, so the SAML-D graph result should not be read as real-world performance. Without PageRank and components, F1 is 0.800 instead of 0.985 (3 seeds), so the pattern explains part of the gain.
- The data is synthetic, so results show how the methods compare, not how they would perform in a real bank.
- HI-Small covers only 10 main days, so its 7-day features are incomplete for most of the training period.
- Loops are only searched within one day. They are rare in HI-Small, and in SAML-D none of the loops found is illicit.
- Even a perfect model cannot reach 100% precision when the alert limit exceeds that day's illicit payments. The results show this ceiling beside each value.
- The streaming job starts again from the stored history if it stops. It cannot resume midway.
- Only the first days of each test period have been replayed through Kafka.
- Everything has run on one machine only. The setup has not been tried on a second one.

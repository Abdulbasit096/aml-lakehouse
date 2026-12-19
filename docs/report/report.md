# Graph-Based Anti-Money Laundering Transaction Monitoring on a Big Data Lakehouse

<div class="byline">
Abdul Basit (B040923000032) and Ibrahim Zuberi (B040923000050)<br>
Fundamentals of Big Data Analytics, KSBL<br>
Project report, December 2026
</div>

## Summary

Banks have to decide which payments deserve a closer look, and they can only review a small share of them. We built a data pipeline on one laptop that ranks payments by money laundering risk, and used it to ask one question: does information about how accounts are connected improve that ranking?

We loaded 14.6 million synthetic payments from two public datasets into a Spark and Delta Lake lakehouse, computed transaction and graph features, and compared three detectors on the same later time period. The results were:

- **Graph features helped on both datasets.** On IBM AMLworld HI-Small, the F1 score rose from 0.215 to 0.406. If analysts review 100 alerts per day, the share that is truly illicit rose from 33% to 76%.
- **The gain is not chance.** It is about 19 times the spread between training runs with different random seeds.
- **The SAML-D result is inflated.** F1 rose from 0.398 to 0.985, but part of this comes from a pattern in how that dataset was generated. We do not read it as evidence of real-world performance.

The pipeline also produces daily alerts with reasons, serves them through SQL and a dashboard, and scores payments from a Kafka stream. Streamed scores matched the batch scores for all 223,012 payments we replayed.

## 1. Introduction

A customer who receives many small payments and quickly forwards the total may look ordinary in every single payment. What stands out is the pattern across accounts. A rule that checks each amount alone can miss it, and a low threshold creates more alerts than a compliance team can review.

Earlier work suggests that network information helps. Altman et al. [1] published the AMLworld datasets and tested tree models and graph neural networks on them. Blanuša et al. [2] found that boosted trees with graph features scored higher than the neural networks they tested. These studies focus on the models. Our proposal asked whether the whole path, from raw files to an explained alert, can be built as a reproducible lakehouse on modest hardware.

Our objectives were to:

1. Build a pipeline that keeps raw, cleaned and analytical data in separate layers.
2. Compute transaction and graph features without using information from the future.
3. Compare fixed rules with boosted trees, with and without graph features.
4. Give analysts searchable alerts that show the main reasons behind each score.

## 2. Data

Both datasets are public and synthetic, so no customer data was used.

| | AMLworld HI-Small [1] | SAML-D [3] |
|---|---|---|
| Payments | 5,078,345 | 9,504,852 |
| Illicit payments | 5,177 (0.102%) | 9,873 (0.104%) |
| Accounts | 515,088 | 855,460 |
| Period | 1 to 18 September 2022 | 7 October 2022 to 23 August 2023 |
| Missing values | None | None |
| Exact duplicates | 9 | 0 |

Profiling the data before modelling led to three decisions.

**The last days of HI-Small are not realistic.** From 11 September, only 1,108 payments remain and 59% of them are illicit (Figure 1). Without a correction they would supply over a third of the illicit payments in the test period and raise every score. We removed them from training and testing, and scored them separately.

![Daily payments and illicit share in HI-Small](tail.png)

*Figure 1. HI-Small per day. The orange days, 11 to 18 September, are left out of the main results.*

**HI-Small contains its own exchange rates.** Payments between two currencies imply a nearly constant rate for each one, so we used those rates to convert amounts to US dollars.

**The unit of SAML-D amounts is not stated.** The typical amount is similar for pounds, yen and Pakistani rupees, so the amounts cannot be in the named currencies. We treated all of them as UK pounds. This is an assumption, but as a single constant it does not change how payments rank by amount.

## 3. Method

### 3.1 Architecture

<div class="flow">
<div>Kaggle CSV files</div><span>↓</span>
<div><b>Bronze</b>: raw rows, unchanged, every field kept as text</div><span>↓</span>
<div><b>Silver</b>: checked, de-duplicated, in US dollars, one format for both datasets</div><span>↓</span>
<div><b>Gold</b>: transaction, history and graph features for every payment</div><span>↓</span>
<div><b>Models</b>: fixed rules and XGBoost, tracked in MLflow</div><span>↓</span>
<div class="row"><div><b>Batch</b>: scores, daily alerts and reasons, SQL, Superset</div><div><b>Stream</b>: Kafka and Spark Structured Streaming</div></div>
</div>

*Figure 2. The pipeline. Batch and streaming load the same registered model.*

| Purpose | Tool |
|---|---|
| Processing | Apache Spark 3.5.8 (PySpark) |
| Storage | Delta Lake 3.3.3 on local disk |
| Graph measures | SciPy 1.14.1, checked against GraphFrames 0.12.3 |
| Models and explanations | XGBoost 2.1.4 and its built-in SHAP values |
| Experiment tracking | MLflow 3.18.2 |
| Streaming | Apache Kafka 3.9.2, Spark Structured Streaming |
| Analyst access | Spark Thrift server, Apache Superset 6.1.0 |

Everything ran on one laptop with an Intel i7-9750H processor and 16 GB of memory.

### 3.2 Cleaning

The bronze layer keeps every field as text, so a value that cannot be read is not silently lost. The silver step removes exact duplicates and sends rows with a bad date, account, amount, currency or label to a quarantine table. The run stops unless silver plus quarantine equals bronze minus duplicates. Both datasets passed this check. No real row needed quarantine, so we tested that path with made-up bad rows.

### 3.3 Features

| Group | Features |
|---|---|
| Transaction | Amount, hour, payment type, currencies and locations, flags for cross-currency, cross-border, high-risk location and self transfers, the sender's payment count and total over 1 hour, 1 day and 7 days, time since the sender last paid, amount against the sender's average |
| Graph | For both accounts: payments in and out, amount received, distinct senders and recipients over 1 day and 7 days, PageRank and size of the connected group. For the pair: whether they were already connected, and whether the payment closes a loop of 2, 3 or 4 payments within a day |

### 3.4 Keeping the future out

A feature that reads later payments would make the results meaningless. We applied one rule everywhere: **a payment's features only use payments with an earlier timestamp.** PageRank and connected groups for a day use the network as it stood at the end of the previous day. For loops, only the payment that closes the loop is marked.

We tested this rule instead of assuming it:

- The history, counterparty and loop features were compared with a slow, simple version of the same definitions on random data, and matched.
- For selected payments, we removed everything at the same time or later. Their features did not change.
- We added two leaks to a copy of the code on purpose. The test failed both times, which shows it can detect them.

### 3.5 Models and evaluation

We split each dataset by time: the first 60% of payments for training, the next 20% for choosing settings, and the last 20% for testing.

| Detector | Description |
|---|---|
| Fixed rules | Large amount, many payments by one sender in 24 hours, and cross-currency or high-risk location. Limits were tuned on training data only |
| XGBoost, transaction features | Boosted trees that see the payment and the sender's own history |
| XGBoost, transaction and graph features | The same method, settings grid and seeds, with the graph features added |

Illicit payments received a higher weight in training, and the test period kept its true proportions. Each XGBoost model was trained with 5 random seeds. We do not report accuracy, because calling every payment legitimate would score 99.9%. We report F1 for the illicit class, the false-positive rate, the area under the precision-recall curve (PR-AUC), and precision when only the top 100, 500 or 1,000 payments per day can be reviewed.

## 4. Results

![F1 and precision at 100 alerts per day for the three detectors](comparison.png)

*Figure 3. Test results, averaged over 5 seeds for the XGBoost models.*

### 4.1 HI-Small

| Test result | Fixed rules | Transaction features | Transaction and graph features |
|---|---|---|---|
| F1 | 0.004 | 0.215 ± 0.010 | **0.406 ± 0.005** |
| Precision | 0.002 | 0.237 ± 0.009 | **0.506 ± 0.048** |
| Recall | 0.901 | 0.198 ± 0.020 | 0.342 ± 0.021 |
| False-positive rate | 50.110% | 0.072% ± 0.010% | **0.039% ± 0.010%** |
| PR-AUC | 0.002 | 0.129 ± 0.003 | **0.350 ± 0.005** |
| Precision at 100 per day | 0.000 | 0.329 ± 0.014 | **0.758 ± 0.021** |
| Precision at 500 per day (maximum 0.753) | 0.000 | 0.197 ± 0.003 | **0.329 ± 0.004** |
| Precision at 1,000 per day (maximum 0.381) | 0.000 | 0.142 ± 0.001 | **0.193 ± 0.002** |

*Values after ± are one standard deviation over 5 seeds. The maximum is what a perfect ranking would reach, because some days have fewer illicit payments than alerts.*

Graph features raised F1 by 0.191, and the weakest run with graph features beat the strongest run without them on every ranking measure. Resampling the test payments gives a 95% interval of 0.168 to 0.214 for the F1 gain. The false-positive rate fell by almost half.

To see which graph features matter, we trained a version without PageRank and connected groups (3 seeds). Its F1 was 0.386. Most of the gain therefore comes from the simpler features, such as payment counts and the number of different counterparties.

### 4.2 SAML-D

| Test result | Fixed rules | Transaction features | Transaction and graph features |
|---|---|---|---|
| F1 | 0.007 | 0.398 ± 0.003 | 0.985 ± 0.002 |
| False-positive rate | 0.138% | 0.040% ± 0.005% | 0.001% ± 0.000% |
| PR-AUC | 0.002 | 0.362 ± 0.001 | 0.996 ± 0.001 |
| Precision at 100 per day (maximum 0.325) | 0.007 | 0.170 ± 0.001 | 0.324 ± 0.000 |

An F1 of 0.985 looked too good, so we looked for the cause before accepting it. It is not a leak from the future, since these features only use the network up to the previous day. We found one clear cause, a pattern in the data. Normal payments between two accounts already in the network almost always stay inside one connected group. Illicit payments often join two separate groups.

| Payments joining two known groups, test period | Normal | Illicit | Illicit in total |
|---|---|---|---|
| SAML-D | 25 | 1,383 | 2,143 |
| HI-Small | 2,828 | 65 | 1,143 |

On SAML-D, that one rule finds 65% of illicit payments with 98% precision. Real customers regularly pay people outside their usual circle, so we believe this comes from how the data was generated. On HI-Small the same rule is of little use, which is why we treat HI-Small as the fair test.

We also trained SAML-D without PageRank and connected groups (3 seeds). Its F1 was 0.800, between the 0.398 with transaction features only and the 0.985 with all graph features. The pattern therefore explains part of the gain, but the simpler graph features still help a lot. They may also reflect how the data was generated, so we stay careful with this result. Two of the three runs reached our limit of 600 trees, so more training might raise this F1 slightly.

### 4.3 Runtime

| Step | HI-Small | SAML-D |
|---|---|---|
| Bronze | 29 s | 23 s |
| Silver | 123 s | 203 s |
| Features | 373 s | 536 s |
| All model training and testing | 52 min | 132 min |
| Scoring and explaining alerts | 101 s | 173 s |

These times are approximate, because other work was sometimes running on the same laptop. The SAML-D training time includes about 12 minutes when the laptop was asleep. The training times exclude the version without PageRank and connected groups.

## 5. From scores to alerts

**Alerts with reasons.** Each day's 100 highest scores become alerts, and each alert lists the five features that raised its score most, based on SHAP values. The scoring model is the one with the best validation result. Of 300 HI-Small alerts, 235 were illicit. Of 6,600 SAML-D alerts, 2,140 were illicit, out of 2,143 in the test period.

**Dashboard.** The tables can be queried with SQL through the Spark Thrift server. A Superset dashboard shows alerts per day, the most common reasons, laundering patterns, regions and a searchable alert list (Figure 4).

![Superset dashboard](dashboard.jpg)

*Figure 4. The alert dashboard, showing the charts for SAML-D. The searchable alert list is below them.*

**Streaming.** A producer replays test payments through Kafka in time order, without their labels. A Spark Structured Streaming job computes the features as payments arrive and scores them with the same model.

| | HI-Small | SAML-D |
|---|---|---|
| Payments replayed | 152,957 | 70,055 |
| Scores that differ from batch | 0 | 0 |
| Payments per second | 1,121 | 1,937 |

The first version did not match. About 1.8% of SAML-D scores differed, because the test period starts in the evening and the streaming code had used network data from earlier that day. Comparing every score with the batch result is what exposed the mistake.

## 6. Differences from the proposal

| Proposal | What we did | Reason |
|---|---|---|
| PageRank and connected groups in GraphFrames | Computed in SciPy, with a test that both agree | One GraphFrames snapshot took 67 seconds, and SAML-D needs 321 |
| External exchange rates | Rates implied by AMLworld | The dataset uses its own fixed rates |
| MinIO object storage | Delta tables on local disk | Not completed in the time available |
| Airflow scheduling | Each step is one `make` command | Not completed in the time available |
| HI-Medium dataset | Downloaded, not processed | Not completed in the time available |
| Graph neural network, if resources permit | Written and tested on a small example, not trained | Not completed in the time available |

## 7. Limitations

- **The data is synthetic.** The results compare methods. They do not predict performance at a real bank, and nothing here was tested on Pakistani payment data.
- **HI-Small is short.** Its test period covers less than three days, and the 7-day features are incomplete for most of the training period.
- **The rules are a weak baseline.** The best rule setting on HI-Small training data flags half of all payments. A bank would use more carefully designed rules.
- **Seed spread is only part of the uncertainty.** It measures randomness in training, not how results would change in another time period.
- **Loops were searched within one day only.** They were rare in HI-Small, and none of those found in SAML-D were illicit.
- **Streaming is a prototype.** We replayed only the first days of each test period, and the job cannot resume midway after a failure.
- **The reasons were not tested with analysts.** We do not know how useful they would be in a real review.

## 8. Conclusion

Information about how accounts are connected clearly improved detection. On HI-Small, our fairer test, it nearly doubled F1 and more than doubled the share of useful alerts when analysts can review 100 per day. Most of that gain came from simple counts that are easy to compute and explain.

Two lessons go beyond the scores. First, a result that looks too good should be investigated: our best number came partly from a quirk of one dataset. Second, testing for leaks and comparing streaming with batch found real errors that the scores alone would have hidden.

The next steps would be to process the larger HI-Medium dataset, add scheduling and object storage, and ask compliance analysts whether the reasons shown with each alert help them decide.

## References

[1] E. Altman, J. Blanuša, L. von Niederäusern, B. Egressy, A. Anghel, and K. Atasu, "Realistic synthetic financial transactions for anti-money laundering models," in *Advances in Neural Information Processing Systems 36*, Datasets and Benchmarks Track, 2023, pp. 29851-29874.

[2] J. Blanuša, M. Cravero Baraja, A. Anghel, L. von Niederäusern, E. Altman, H. Pozidis, and K. Atasu, "Graph feature preprocessor: Real-time subgraph-based feature extraction for financial crime detection," in *Proc. 5th ACM Int. Conf. AI in Finance*, 2024, doi: 10.1145/3677052.3698674.

[3] B. Oztas, D. Cetinkaya, F. Adedoyin, M. Budka, H. Dogan, and G. Aksu, "Enhancing anti-money laundering: Development of a synthetic transaction monitoring dataset," in *Proc. IEEE Int. Conf. e-Business Engineering*, 2023, pp. 47-54, doi: 10.1109/ICEBE59045.2023.00028.

## Appendix: running the project

The repository's `README.md` has the full setup. After adding a Kaggle token to `.env`, the main results come from:

```
make setup
make download
make bronze
make silver
make features
make train
make test
```

`docs/PROGRESS.md` records every step, what it produced and what went wrong. `docs/results.md` holds the complete result tables.

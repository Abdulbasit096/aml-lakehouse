# Progress

## Iteration 1: Foundation (2026-12-19)

Machine: macOS Intel i7-9750H, 16 GB RAM. Pinned: Python 3.11, Java 17 (Temurin 17.0.21.1), Spark 3.5.8, Delta 3.3.3, GraphFrames 0.12.3. GraphFrames 0.12.3 is built against Spark 3.5.8, which is why that Spark version was chosen.

### Checks

| Check | AMLworld HI-Small | SAML-D |
|---|---|---|
| Source lines minus header | 5,078,345 | 9,504,852 |
| Bronze rows | 5,078,345 | 9,504,852 |
| Illicit rows | 5,177 | 9,873 |
| Label rate | 0.10194% | 0.10387% |
| Accounts | 515,088 | 855,460 |
| Null values | 0 | 0 |
| Unparseable timestamps, labels, or amounts (including amounts of zero or less) | 0 | 0 |
| Extra copies of exact duplicates | 9 | 0 |
| First timestamp | 2022-09-01 00:00 | 2022-10-07 10:35:19 |
| Last timestamp | 2022-09-18 16:18 | 2023-08-23 10:57:12 |
| Active days | 18 | 321 |
| 60% / 80% time quantile | 09-06 13:36 / 09-08 16:12 | 2023-04-16 21:09 / 2023-06-19 22:07 |
| Bronze load time | 28.6 s | 23.2 s |

Load times were measured with 5 cores and 3 GB while another Spark job was running.

### Findings that affect later iterations

1. **HI-Small has an artificial tail.** Sept 1 to 10 holds almost all rows. Sept 11 to 18 holds only 1,108 rows, of which 655 are illicit (59%). From the 80% quantile onward there are 1,798 illicit rows, so the tail supplies 36% of them. Scoring it would inflate the results.
2. **Precision at K has a low ceiling.** HI-Small has 322 to 539 illicit rows per day on Sept 1 to 10, so precision at 1,000 alerts per day cannot exceed about 54% on any day. SAML-D averages 30.8 per active day, so precision at 100 cannot exceed about 31% on an average day. Results should show the ceiling beside each value.
3. **AMLworld contains its own exchange rates.** For 13 currencies, rows paid in one currency and received in US dollars (or the reverse), with both amounts at least 100, imply a nearly constant rate. For example, the euro ranges from 1.17169 to 1.17188 over 22,264 rows. Bitcoin also works, at about 11,882 US dollars, but only 4 direct dollar rows have at least 0.1 BTC, so that rate rests on little data.
4. **SAML-D amounts look like they share one currency.** The median amount is between 6,045 and 7,650 for all 13 payment currencies, including yen, naira and Pakistani rupees. Converting by the currency column would make equal-looking payments differ by orders of magnitude. The dataset page has not been checked for a stated unit.

### What failed and was fixed

- Kaggle CLI 2.2.5 does not declare its `six` dependency, and PySpark does not declare `numpy`. Both are pinned.
- Collected timestamps were shifted by five hours to local time. The session now forces UTC, with a test.

### Clean checkout

`make setup` and `make test` passed in a fresh clone on this machine (5 tests, 53 s in total, with package caches already warm). It has not been tried on a second machine.

## Iteration 2: Silver and features (2026-12-19)

### Step 1. Decisions taken before building

- **HI-Small tail:** Sept 11 to 18 stays in silver and gold, but is left out of train, validation and test. It is scored separately.
- **Exchange rates:** taken from AMLworld itself.
- **SAML-D amounts:** treated as pounds. I searched the authors' paper and Kaggle page and neither states a unit, so this is an assumption. It is one constant for the whole dataset, so it cannot change how payments rank by amount.

### Step 2. Reference files (`python -m aml.clean.rates`)

- `reference/exchange_rates.csv` holds 14 rates implied by AMLworld payments with dollars on one side, plus the dollar itself. Each rate is total dollars divided by total units. Bitcoin uses 1,509 payments this way, which settles the earlier worry about it resting on 4 rows.
- `reference/high_risk_locations.csv` holds Mexico, Turkey, Morocco and the UAE, the four countries the SAML-D authors name. I did not add countries from the label rates, because those rates include the test period.

### Step 3. Silver (`make silver`)

Exact duplicates are removed by a hash of the whole row. Rows with a bad timestamp, account, amount, currency or label go to a quarantine table with the reason.

| | AMLworld HI-Small | SAML-D |
|---|---|---|
| Bronze rows | 5,078,345 | 9,504,852 |
| Duplicates removed | 9 | 0 |
| Silver rows | 5,078,336 | 9,504,852 |
| Quarantined rows | 0 | 0 |
| Accounts in `dim_account` | 515,088 | 855,460 |
| Time | 122.6 s | 202.7 s |

Silver plus quarantine equals bronze minus duplicates for both, and the job stops if it does not. The times are from before I cached the de-duplicated rows, and a test was running alongside. The real data never triggers quarantine, so a unit test covers each reason.

SAML-D has no bank field, so its account key is `NA_` plus the account number. The `pattern` column is the label under another name, so it is kept for analysis and never used as a feature.

### Step 4. Features (`make features`)

| Group | Features |
|---|---|
| Transaction | Amount, log amount, hour, payment type, currencies, locations, cross-currency, cross-border, high-risk location and self-transfer flags, the sender's payment count and total over 1 hour, 1 day and 7 days, seconds since the sender last paid, amount against the sender's past mean |
| Graph | For both accounts: in-degree, out-degree, amount received, distinct senders and distinct recipients over 1 day and 7 days, PageRank, component size. For the pair: same component, and closed cycles of 2, 3 and 4 payments |

How the leakage rule is kept:

- History covers payments strictly before the current timestamp. Payments sharing a timestamp cannot see each other, which matters because HI-Small only records minutes.
- Only the payment that closes a cycle is marked. Marking earlier payments would use the future.
- PageRank and components for a day use edges up to the end of the previous day. On the first day they are zero.

HI-Small has only 10 main days, so the 7-day window is incomplete for most of its training rows.

| Time | AMLworld HI-Small | SAML-D |
|---|---|---|
| Daily snapshots | 46.1 s | 189.5 s |
| Window features | 158.2 s | 199.9 s |
| Cycles | 80.2 s | 37.7 s |
| Total with writing | 373.2 s | 536.1 s |

No other Spark job ran during these builds, but I was editing and running small tests.

**Change from the proposal.** One GraphFrames snapshot (PageRank and components) of the full HI-Small graph took 67 s. SAML-D needs one for each of its 321 days, which would take hours. The graph of distinct account pairs is only about a million edges, so SciPy computes the daily snapshots in memory. A test shows that its PageRank and components match GraphFrames.

### Step 5. Checks

1. Every history, degree, distinct-count and cycle feature equals a slow plain-Python version on random data with many ties, repeats and cycles.
2. Removing every other payment at or after a payment's timestamp leaves all its features unchanged.
3. I planted two leaks in a copy of the code, one letting tied payments see each other and one using same-day snapshots. Check 2 failed on both, so it can detect leaks.
4. Gold has the same row count and number of distinct ids as silver.

### Findings

1. **Cycles are rare within one day.** In HI-Small, 1,094 payments close a 2-cycle (150 illicit), 20 a 3-cycle (13 illicit) and 2 a 4-cycle (both illicit). In SAML-D, 92,038 close a 2-cycle and none is illicit. It has no 3 or 4 payment cycles within a day.
2. **The hub cap of 50 does not affect this.** It removes 10% of HI-Small edges and 33% of SAML-D edges from the cycle search. Raising it to 300 added 5 and 6 payments with a cycle, none of them illicit, so I kept 50.

### What failed and was fixed

- XGBoost could not load on macOS because `libomp.dylib` was missing. `make setup` now points it at the copy inside the scikit-learn package.

## Iteration 3: Models (2026-12-19)

### Step 1. Set-up

- Split by time, 60 / 20 / 20, with the HI-Small tail left out and scored separately.
- Rules are tuned on training data only. Both XGBoost models choose from the same four settings on validation data, then train with 5 seeds.
- A trial on a tenth of the HI-Small training data ran end to end before the full run.

### Step 2. Checking a result that looked too good

On SAML-D, the graph model reached a validation PR-AUC of 0.994, against 0.338 for the best transaction-only setting. I checked for a mistake before accepting it.

- No single graph feature separates the classes. The best one alone reaches a PR-AUC of 0.02.
- The cause is one pattern in the data. Normal payments between two accounts that are already in the network almost always stay inside one connected group. Illicit payments often join two separate groups.

| Payments joining two known groups | Normal | Illicit | All illicit in the split |
|---|---|---|---|
| SAML-D train | 15 | 3,417 | 5,742 |
| SAML-D validation | 0 | 1,191 | 1,988 |
| SAML-D test | 25 | 1,383 | 2,143 |
| HI-Small test | 2,828 | 65 | 1,143 |

On the SAML-D test period, that single rule has 98% precision and 65% recall. It only uses the network up to the previous day, so it does not read the future. It looks like a result of how SAML-D was generated, and real customers regularly pay new people outside their usual group. The same rule is of little use on HI-Small.

So I added a third XGBoost model that keeps the graph features but drops PageRank and components. It shows how much the graph features help without this pattern.

### Step 3. Results (`make train`)

The full tables are in `results.md`, which is generated from the saved runs.

| Test period | Fixed rules | Transaction features | Transaction and graph features |
|---|---|---|---|
| HI-Small F1 | 0.004 | 0.215 ± 0.010 | 0.406 ± 0.005 |
| HI-Small precision at 100 alerts per day | 0.000 | 0.329 ± 0.014 | 0.758 ± 0.021 |
| SAML-D F1 | 0.007 | 0.398 ± 0.003 | 0.985 ± 0.002 |
| SAML-D precision at 100 alerts per day (maximum 0.325) | 0.007 | 0.170 ± 0.001 | 0.324 ± 0.000 |

**Do the graph features help? Yes, on both datasets, by far more than the spread between seeds.** On HI-Small they add 0.191 to F1, about 19 times the larger seed spread, and the weakest graph run beats the strongest transaction run. On SAML-D they add 0.587, but Step 2 explains why that number is inflated. HI-Small is the better evidence.

Limits of these results:

- The rules baseline is weak. On HI-Small, the rule setting with the best training F1 flags half of all payments, so it is not a realistic bank rule set.
- The HI-Small test period is under three days, and its first day is partial.
- The seed spread only measures randomness in training. The interval from resampling test payments is in `results.md`.
- Training took 52 minutes for HI-Small and 132 minutes for SAML-D, with up to 6.0 GB of memory in Python. Code was being written and tested on the same machine, so single training times are approximate.

### Step 4. Model without PageRank and components

This run uses 3 seeds and is in progress.

### What failed and was fixed

- The first trial run could not open the feature files, because Spark returns paths with a `file:` prefix.
- I stopped the queued extra model by mistake just as it started, and restarted it. No results were lost.

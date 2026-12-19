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

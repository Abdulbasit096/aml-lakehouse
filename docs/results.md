# Results

This file is written by `python -m aml.models.report`. Do not edit it by hand.

All XGBoost models use the same split and the same settings grid. The two main ones use 5 seeds, the one without PageRank and components uses 3. Settings, early stopping and the alert threshold come from validation data. Values are the mean over the seeds, ± one standard deviation. The class weight is the negative to positive ratio raised to the exponent shown.

## AMLworld HI-Small

| Split | Rows | Illicit | From | To |
|---|---|---|---|---|
| train | 3,046,184 | 2,296 | 2022-09-01 00:00:00 | 2022-09-06 13:33:00 |
| val | 1,015,299 | 1,083 | 2022-09-06 13:34:00 | 2022-09-08 16:08:00 |
| test | 1,015,745 | 1,143 | 2022-09-08 16:09:00 | 2022-09-10 23:59:00 |
| tail | 1,108 | 655 | 2022-09-11 00:05:00 | 2022-09-18 16:18:00 |

| Test result | Fixed rules | XGBoost, transaction features | XGBoost, transaction and graph features | XGBoost, graph features without PageRank and components |
|---|---|---|---|---|
| F1, illicit class | 0.004 | 0.215 ± 0.010 | 0.406 ± 0.005 | 0.386 ± 0.003 |
| Precision | 0.002 | 0.237 ± 0.009 | 0.506 ± 0.048 | 0.485 ± 0.044 |
| Recall | 0.901 | 0.198 ± 0.020 | 0.342 ± 0.021 | 0.322 ± 0.017 |
| False-positive rate | 50.110% | 0.072% ± 0.010% | 0.039% ± 0.010% | 0.039% ± 0.009% |
| PR-AUC | 0.002 | 0.129 ± 0.003 | 0.350 ± 0.005 | 0.321 ± 0.009 |
| Precision at 100 alerts per day (perfect model: 1.000) | 0.000 | 0.329 ± 0.014 | 0.758 ± 0.021 | 0.692 ± 0.025 |
| Precision at 500 alerts per day (perfect model: 0.753) | 0.000 | 0.197 ± 0.003 | 0.329 ± 0.004 | 0.316 ± 0.006 |
| Precision at 1000 alerts per day (perfect model: 0.381) | 0.000 | 0.142 ± 0.001 | 0.193 ± 0.002 | 0.189 ± 0.001 |
| Recall at 100 alerts per day | 0.000 | 0.086 ± 0.004 | 0.199 ± 0.005 | 0.182 ± 0.006 |
| Recall at 500 alerts per day | 0.000 | 0.258 ± 0.003 | 0.431 ± 0.005 | 0.414 ± 0.007 |
| Recall at 1000 alerts per day | 0.001 | 0.373 ± 0.003 | 0.505 ± 0.006 | 0.496 ± 0.003 |
| F1 on the Sept 11 to 18 tail, scored separately | not run | 0.460 ± 0.021 | 0.774 ± 0.019 | 0.750 ± 0.014 |
| Time (rules: tuning; XGBoost: median training run) | 2 s | 46 s | 320 s | 1393 s |

**What the graph features add**

| Metric | Gain (mean) | Larger seed spread of the two models | Weakest graph seed beats strongest transaction seed |
|---|---|---|---|
| F1 | +0.191 | 0.010 | yes |
| PR-AUC | +0.221 | 0.005 | yes |
| Precision at 100 | +0.429 | 0.021 | yes |
| Precision at 500 | +0.132 | 0.004 | yes |
| Precision at 1000 | +0.051 | 0.002 | yes |

Resampling the test payments gives a 95% interval of +0.168 to +0.214 for the F1 gain.

Without PageRank and components, the mean F1 gain over transaction features is +0.171 instead of +0.191.

Graph features carry 34% of the total split gain of the graph model. The largest shares are `payment_type` (21%), `amount_usd` (8%), `secs_since_last_sent` (8%), `amount_vs_sender_mean` (5%), `log_amount` (4%), `from_fan_out_1d` (4%), `to_in_usd_7d` (4%), `currency_paid` (3%).

Rules tuned on training data: amount above 979 US dollars, more than 2532 payments from the sender in the previous 24 hours, cross-currency or high-risk location. A payment is flagged when at least 1 of the 3 fire.

Settings chosen on validation data: XGBoost, transaction features: depth 10, class weight exponent 0.5; XGBoost, transaction and graph features: depth 10, class weight exponent 0.5; XGBoost, graph features without PageRank and components: depth 10, class weight exponent 0.5.

The whole run took 52 minutes and used at most 3.8 GB in Python.

## SAML-D

| Split | Rows | Illicit | From | To |
|---|---|---|---|---|
| train | 5,702,911 | 5,742 | 2022-10-07 10:35:19 | 2023-04-16 21:10:33 |
| val | 1,900,970 | 1,988 | 2023-04-16 21:10:37 | 2023-06-19 22:08:51 |
| test | 1,900,971 | 2,143 | 2023-06-19 22:08:52 | 2023-08-23 10:57:12 |

| Test result | Fixed rules | XGBoost, transaction features | XGBoost, transaction and graph features | XGBoost, graph features without PageRank and components |
|---|---|---|---|---|
| F1, illicit class | 0.007 | 0.398 ± 0.003 | 0.985 ± 0.002 | 0.800 ± 0.003 |
| Precision | 0.006 | 0.487 ± 0.025 | 0.993 ± 0.004 | 0.944 ± 0.014 |
| Recall | 0.008 | 0.337 ± 0.011 | 0.977 ± 0.002 | 0.694 ± 0.012 |
| False-positive rate | 0.138% | 0.040% ± 0.005% | 0.001% ± 0.000% | 0.005% ± 0.001% |
| PR-AUC | 0.002 | 0.362 ± 0.001 | 0.996 ± 0.001 | 0.790 ± 0.001 |
| Precision at 100 alerts per day (perfect model: 0.325) | 0.007 | 0.170 ± 0.001 | 0.324 ± 0.000 | 0.267 ± 0.000 |
| Precision at 500 alerts per day (perfect model: 0.065) | 0.003 | 0.045 ± 0.000 | 0.065 ± 0.000 | 0.058 ± 0.000 |
| Precision at 1000 alerts per day (perfect model: 0.032) | 0.003 | 0.025 ± 0.000 | 0.032 ± 0.000 | 0.030 ± 0.000 |
| Recall at 100 alerts per day | 0.023 | 0.522 ± 0.004 | 0.998 ± 0.001 | 0.821 ± 0.001 |
| Recall at 500 alerts per day | 0.051 | 0.690 ± 0.006 | 1.000 ± 0.000 | 0.889 ± 0.001 |
| Recall at 1000 alerts per day | 0.091 | 0.757 ± 0.003 | 1.000 ± 0.000 | 0.920 ± 0.001 |
| Time (rules: tuning; XGBoost: median training run) | 4 s | 372 s | 495 s | 778 s |

**What the graph features add**

| Metric | Gain (mean) | Larger seed spread of the two models | Weakest graph seed beats strongest transaction seed |
|---|---|---|---|
| F1 | +0.587 | 0.003 | yes |
| PR-AUC | +0.634 | 0.001 | yes |
| Precision at 100 | +0.154 | 0.001 | yes |
| Precision at 500 | +0.020 | 0.000 | yes |
| Precision at 1000 | +0.008 | 0.000 | yes |

Resampling the test payments gives a 95% interval of +0.569 to +0.606 for the F1 gain.

Without PageRank and components, the mean F1 gain over transaction features is +0.402 instead of +0.587.

Graph features carry 81% of the total split gain of the graph model. The largest shares are `to_in_degree_1d` (21%), `to_pagerank` (20%), `same_component` (10%), `payment_type` (6%), `to_component_size` (5%), `from_component_size` (4%), `to_in_usd_1d` (3%), `from_in_degree_7d` (3%).

Rules tuned on training data: amount above 58,328 US dollars, more than 251 payments from the sender in the previous 24 hours, cross-currency or high-risk location. A payment is flagged when at least 2 of the 3 fire.

Settings chosen on validation data: XGBoost, transaction features: depth 6, class weight exponent 0.5; XGBoost, transaction and graph features: depth 10, class weight exponent 1.0; XGBoost, graph features without PageRank and components: depth 10, class weight exponent 0.5.

The whole run took 132 minutes and used at most 6.0 GB in Python.

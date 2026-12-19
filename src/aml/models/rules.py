"""Baseline: three fixed rules. Their thresholds are tuned on the training split only.

(a) amount above a USD threshold
(b) more than N payments from the sender in the previous 24 hours
(c) cross-currency payment, or a high-risk location where the source has locations
"""
import numpy as np

from aml.models.metrics import flag_metrics


def rule_inputs(data):
    def col(name):
        return data.X[:, data.names.index(name)] if name in data.names else np.zeros(len(data.y), np.float32)

    return col("amount_usd"), col("sent_count_1d"), (col("is_cross_currency") + col("is_high_risk_location")) > 0


def rules_fired(inputs, amount, count):
    a, n, flag = inputs
    return (a > amount).astype(np.int8) + (n > count) + flag


def tune(inputs, y):
    """Try amount and count percentiles, and whether 1, 2 or all 3 rules must fire. Keep the best F1."""
    percentiles = [50, 75, 90, 95, 99, 99.5, 99.9]
    best = (-1.0, None)
    for amount in np.unique(np.percentile(inputs[0], percentiles)):
        for count in np.unique(np.percentile(inputs[1], percentiles)):
            fired = rules_fired(inputs, amount, count)
            for need in (1, 2, 3):
                f1 = flag_metrics(y, fired >= need)["f1"]
                if f1 > best[0]:
                    best = (f1, {"amount": float(amount), "count": float(count), "need": need})
    return best[1]

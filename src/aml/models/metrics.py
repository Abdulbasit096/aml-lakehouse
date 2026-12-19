"""Metrics for rare positives. Plain accuracy is never reported."""
import numpy as np
from sklearn.metrics import average_precision_score, precision_recall_curve

BUDGETS = (100, 500, 1000)


def best_threshold(y, score):
    """The score cut-off with the highest F1. Call it on validation (or training) data only."""
    p, r, cut = precision_recall_curve(y, score)
    f1 = 2 * p[:-1] * r[:-1] / np.maximum(p[:-1] + r[:-1], 1e-12)
    return cut[np.argmax(f1)]


def flag_metrics(y, flagged):
    tp, fp = int((flagged & (y == 1)).sum()), int((flagged & (y == 0)).sum())
    fn, tn = int((y == 1).sum()) - tp, int((y == 0).sum()) - fp
    return {"f1": 2 * tp / max(2 * tp + fp + fn, 1), "precision": tp / max(tp + fp, 1),
            "recall": tp / max(tp + fn, 1), "fpr": fp / max(fp + tn, 1), "alerts": tp + fp}


def budget_metrics(y, score, day, tiebreak=None):
    """Alert the K highest scores of each day. Precision is over all alerts of the period.

    ceiling_at_K is the same number for a perfect ranking: days with fewer than K illicit
    payments cannot reach 100%.
    """
    tiebreak = np.zeros(len(y)) if tiebreak is None else tiebreak
    order = np.lexsort((-tiebreak, -score, day))
    d, yy = day[order], y[order]
    starts = np.flatnonzero(np.r_[True, d[1:] != d[:-1]])
    sizes = np.diff(np.r_[starts, len(d)])
    rank = np.arange(len(d)) - np.repeat(starts, sizes)
    bad_per_day = np.add.reduceat(yy.astype(np.int64), starts)
    out = {}
    for k in BUDGETS:
        alerts = np.minimum(sizes, k).sum()
        hits = int(yy[rank < k].sum())
        out[f"p_at_{k}"] = hits / alerts
        out[f"recall_at_{k}"] = hits / max(bad_per_day.sum(), 1)
        out[f"ceiling_at_{k}"] = np.minimum(bad_per_day, k).sum() / alerts
    return out


def evaluate(y, score, threshold, day, tiebreak=None):
    return {**flag_metrics(y, score >= threshold), "pr_auc": average_precision_score(y, score),
            **budget_metrics(y, score, day, tiebreak)}

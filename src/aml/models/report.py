"""Write docs/results.md from the saved training results.

    python -m aml.models.report
"""
import json

import numpy as np

from aml.common.spark import ROOT
from aml.features.build import GRAPH_FEATURES
from aml.ingest.bronze import SOURCES
from aml.models.metrics import BUDGETS

TITLES = {"amlworld_hi_small": "AMLworld HI-Small", "samld": "SAML-D"}
ALL_MODELS = {"rules": "Fixed rules", "xgb_transaction": "XGBoost, transaction features", "xgb_graph": "XGBoost, transaction and graph features",
          "xgb_graph_local": "XGBoost, graph features without PageRank and components"}


def spread(runs, key, pct=False):
    v = np.array([r[key] for r in runs])
    s = (lambda x: f"{x:.3%}") if pct else (lambda x: f"{x:.3f}")
    return s(v.mean()) + (f" ± {s(v.std(ddof=1))}" if len(v) > 1 else "")


def bootstrap_f1_gain(flags, y, draws=1000):
    """95% interval of the F1 gain when test payments are resampled, averaged over seeds.

    F1 depends only on rows that are illicit or flagged, so only those are resampled.
    flags: {model: (seeds, rows) bool}
    """
    use = (y == 1) | np.any([f.any(0) for f in flags.values()], axis=0)
    yy = y[use].astype(float)
    w = np.random.default_rng(0).poisson(1.0, (draws, use.sum())).astype(float)
    f1 = {}
    for name, f in flags.items():
        f = f[:, use].astype(float)
        tp, flagged = w @ (f * yy).T, w @ f.T
        f1[name] = (2 * tp / (flagged + (w @ yy)[:, None])).mean(1)
    return np.percentile(f1["xgb_graph"] - f1["xgb_transaction"], [2.5, 97.5])


def section(source, r):
    m, split = r["models"], r["split"]
    MODELS = {k: v for k, v in ALL_MODELS.items() if k in m}
    lines = [f"## {TITLES[source]}", "", "| Split | Rows | Illicit | From | To |", "|---|---|---|---|---|"]
    for k, s in split.items():
        if s["rows"]:
            lines.append(f"| {k} | {s['rows']:,} | {s['illicit']:,} | {s['from'].replace('T', ' ')} | {s['to'].replace('T', ' ')} |")
    lines += ["", "| Test result | " + " | ".join(MODELS.values()) + " |", "|---" * (len(MODELS) + 1) + "|"]
    rows = [("F1, illicit class", "f1", False), ("Precision", "precision", False), ("Recall", "recall", False),
            ("False-positive rate", "fpr", True), ("PR-AUC", "pr_auc", False)]
    rows += [(f"Precision at {k} alerts per day (perfect model: {m['rules']['runs'][0][f'ceiling_at_{k}']:.3f})", f"p_at_{k}", False) for k in BUDGETS]
    rows += [(f"Recall at {k} alerts per day", f"recall_at_{k}", False) for k in BUDGETS]
    for title, key, pct in rows:
        lines.append(f"| {title} | " + " | ".join(spread(m[x]["runs"], key, pct) for x in MODELS) + " |")
    if "tail_f1" in m["xgb_graph"]["runs"][0]:
        lines.append("| F1 on the Sept 11 to 18 tail, scored separately | not run | " + " | ".join(spread(m[x]["runs"], "tail_f1") for x in list(MODELS)[1:]) + " |")
    lines.append(f"| Time (rules: tuning; XGBoost: median training run) | {m['rules']['seconds']:.0f} s | " + " | ".join(
        f"{np.median([q['train_seconds'] for q in m[x]['runs']]):.0f} s" for x in list(MODELS)[1:]) + " |")

    a, b = m["xgb_transaction"]["runs"], m["xgb_graph"]["runs"]
    saved = {x: np.load(ROOT / "data" / "models" / f"{source}-{x}-test_scores.npz") for x in ("xgb_transaction", "xgb_graph")}
    y = saved["xgb_graph"]["label"]
    flags = {x: np.stack([saved[x][f"seed_{q['seed']}"] >= q["threshold"] for q in m[x]["runs"]]) for x in saved}
    low, high = bootstrap_f1_gain(flags, y)
    lines += ["", "**What the graph features add**", "",
              "| Metric | Gain (mean) | Larger seed spread of the two models | Weakest graph seed beats strongest transaction seed |", "|---|---|---|---|"]
    for title, key in [("F1", "f1"), ("PR-AUC", "pr_auc")] + [(f"Precision at {k}", f"p_at_{k}") for k in BUDGETS]:
        va, vb = np.array([q[key] for q in a]), np.array([q[key] for q in b])
        lines.append(f"| {title} | {vb.mean() - va.mean():+.3f} | {max(va.std(ddof=1), vb.std(ddof=1)):.3f} | {'yes' if vb.min() > va.max() else 'no'} |")
    lines += ["", f"Resampling the test payments gives a 95% interval of {low:+.3f} to {high:+.3f} for the F1 gain."]

    if "xgb_graph_local" in m:
        mean = {x: np.mean([q["f1"] for q in m[x]["runs"]]) for x in list(MODELS)[1:]}
        lines += ["", f"Without PageRank and components, the mean F1 gain over transaction features is {mean['xgb_graph_local'] - mean['xgb_transaction']:+.3f} "
                  f"instead of {mean['xgb_graph'] - mean['xgb_transaction']:+.3f}."]

    gain = m["xgb_graph"]["gain"]
    share = sum(v for k, v in gain.items() if k in GRAPH_FEATURES)
    top = ", ".join(f"`{k}` ({v:.0%})" for k, v in list(gain.items())[:8])
    rule = m["rules"]["setting"]
    lines += ["", f"Graph features carry {share:.0%} of the total split gain of the graph model. The largest shares are {top}.",
              "", f"Rules tuned on training data: amount above {rule['amount']:,.0f} US dollars, more than {rule['count']:.0f} payments "
              f"from the sender in the previous 24 hours, cross-currency or high-risk location. A payment is flagged when at least {rule['need']} of the 3 fire.",
              "", "Settings chosen on validation data: " + "; ".join(
                  f"{MODELS[x]}: depth {m[x]['setting']['max_depth']}, class weight exponent {m[x]['setting']['weight']}" for x in list(MODELS)[1:]) + ".",
              "", f"The whole run took {r['seconds'] / 60:.0f} minutes and used at most {r['peak_rss_gb']:.1f} GB in Python.", ""]
    return lines


def main():
    lines = ["# Results", "", "This file is written by `python -m aml.models.report`. Do not edit it by hand.", "",
             "All XGBoost models use the same split and the same settings grid. The two main ones use 5 seeds, the one without PageRank and components uses 3. Settings, early stopping and the "
             "alert threshold come from validation data. Values are the mean over the seeds, ± one standard deviation. "
             "The class weight is the negative to positive ratio raised to the exponent shown.", ""]
    for source in SOURCES:
        path = ROOT / "docs" / f"results_{source}.json"
        if path.exists():
            lines += section(source, json.loads(path.read_text()))
    (ROOT / "docs" / "results.md").write_text("\n".join(lines))
    print("\n".join(lines))


if __name__ == "__main__":
    main()

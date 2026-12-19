"""Compare fixed rules, XGBoost on transaction features, and XGBoost with graph features added.

Settings are chosen on validation data, separately for each feature set from the same grid.
The test split is only scored. Results go to docs/results_<source>.json and MLflow.

    python -m aml.models.train [--source NAME] [--seeds 5] [--sample] [--ablation]
"""
import argparse
import json
import resource
import sys
import time
from itertools import product

import mlflow
import numpy as np
import xgboost as xgb

from aml.common.spark import ROOT
from aml.features.build import GRAPH_FEATURES, TRANSACTION_FEATURES
from aml.ingest.bronze import SOURCES
from aml.models import rules
from aml.models.data import DAY, load, splits
from aml.models.metrics import best_threshold, evaluate, flag_metrics

FEATURE_SETS = {"xgb_transaction": TRANSACTION_FEATURES, "xgb_graph": TRANSACTION_FEATURES + GRAPH_FEATURES}
# Added after SAML-D's graph model scored almost perfectly: its simulator rarely lets a normal payment
# join two separate groups of accounts, which PageRank and components reveal (docs/PROGRESS.md).
SNAPSHOT_FEATURES = ["from_pagerank", "to_pagerank", "from_component_size", "to_component_size", "same_component"]
ABLATION = {"xgb_graph_local": [f for f in TRANSACTION_FEATURES + GRAPH_FEATURES if f not in SNAPSHOT_FEATURES]}
# weight: share of the full negative/positive ratio, as an exponent (1 = full ratio, 0.5 = its square root)
GRID = [{"max_depth": d, "weight": w} for d, w in product((6, 10), (0.5, 1.0))]
ROUNDS, PATIENCE = 600, 40


def fit(dtrain, dval, ratio, setting, seed):
    params = {"objective": "binary:logistic", "eval_metric": "aucpr", "tree_method": "hist", "eta": 0.1,
              "max_depth": setting["max_depth"], "scale_pos_weight": ratio ** setting["weight"],
              "min_child_weight": 5, "subsample": 0.8, "colsample_bytree": 0.8, "seed": seed, "nthread": 10}
    return xgb.train(params, dtrain, ROUNDS, evals=[(dval, "val")], early_stopping_rounds=PATIENCE, verbose_eval=False)


def predict(booster, dmatrix):
    return booster.predict(dmatrix, iteration_range=(0, booster.best_iteration + 1))


def run_rules(source, data, masks, y, test_day):
    start = time.time()
    inputs = rules.rule_inputs(data)
    part = {k: tuple(c[m] for c in inputs) for k, m in masks.items()}
    setting = rules.tune(part["train"], y["train"])
    fired = rules.rules_fired(part["test"], setting["amount"], setting["count"])
    entry = {"setting": setting, "seconds": time.time() - start, "runs": [
        evaluate(y["test"], fired, setting["need"], test_day, tiebreak=part["test"][0])]}
    with mlflow.start_run(run_name=f"{source}-rules"):
        mlflow.log_params({"source": source, "model": "rules", **setting})
        mlflow.log_metrics({f"test_{k}": float(v) for k, v in entry["runs"][0].items()})
    print("rules", setting, json.dumps(entry["runs"][0]), flush=True)
    return entry


def run(source, seeds, sample, ablation=False):
    began = time.time()
    data = load(source)
    masks = splits(source, data.t)
    if sample:  # keep the split boundaries, use a tenth of the training rows
        masks["train"] &= np.random.default_rng(0).random(len(data.t)) < 0.1
    day = data.t // DAY
    y = {k: data.y[m] for k, m in masks.items()}
    test_day = day[masks["test"]]
    result = {"source": source, "split": {
        k: {"rows": int(m.sum()), "illicit": int(y[k].sum()),
            **({"from": str(data.t[m].min().astype("datetime64[s]")), "to": str(data.t[m].max().astype("datetime64[s]")),
                "days": len(np.unique(day[m]))} if m.any() else {})} for k, m in masks.items()}, "models": {}}
    print(f"{source}: loaded in {time.time() - began:.1f}s", json.dumps(result["split"]), flush=True)

    out = ROOT / ("data" if sample else "docs") / f"results_{source}.json"
    scores = json.loads(out.read_text())["models"] if ablation else {"rules": run_rules(source, data, masks, y, test_day)}

    ratio = float((y["train"] == 0).sum() / y["train"].sum())
    models_dir = ROOT / "data" / "models"
    models_dir.mkdir(parents=True, exist_ok=True)
    for name, wanted in (ABLATION if ablation else FEATURE_SETS).items():
        cols = data.columns(wanted)
        names, types = [data.names[i] for i in cols], [data.types[i] for i in cols]

        def matrix(split, ref=None):
            X = data.X[np.ix_(masks[split], cols)]
            kw = {"label": y[split], "feature_names": names, "feature_types": types, "enable_categorical": True}
            return xgb.QuantileDMatrix(X, ref=ref, **kw)

        dtrain = matrix("train")
        d = {"val": matrix("val", dtrain), "test": matrix("test", dtrain)}
        if masks["tail"].any():
            d["tail"] = matrix("tail", dtrain)
        start = time.time()
        test_scores = {}
        tried = [(fit(dtrain, d["val"], ratio, s, seed=0).best_score, i) for i, s in enumerate(GRID)]
        setting = GRID[max(tried)[1]]
        print(name, f"{len(names)} features; grid in {time.time() - start:.0f}s:",
              [(GRID[i], round(v, 4)) for v, i in tried], "->", setting, flush=True)
        entry = {"setting": setting, "features": names, "grid": [{**GRID[i], "val_pr_auc": v} for v, i in tried],
                 "runs": [], "gain": {}}
        for seed in range(1, seeds + 1):
            start = time.time()
            booster = fit(dtrain, d["val"], ratio, setting, seed)
            seconds = time.time() - start
            threshold = best_threshold(y["val"], predict(booster, d["val"]))
            test_scores[f"seed_{seed}"] = predict(booster, d["test"])
            m = evaluate(y["test"], test_scores[f"seed_{seed}"], threshold, test_day)
            m |= {"seed": seed, "train_seconds": seconds, "trees": booster.best_iteration + 1,
                  "val_pr_auc": booster.best_score, "threshold": float(threshold)}
            if "tail" in d:
                m["tail_f1"] = flag_metrics(y["tail"], predict(booster, d["tail"]) >= threshold)["f1"]
            entry["runs"].append(m)
            for k, v in booster.get_score(importance_type="total_gain").items():
                entry["gain"][k] = entry["gain"].get(k, 0) + v
            if not sample:
                booster.save_model(models_dir / f"{source}-{name}-{seed}.json")
            with mlflow.start_run(run_name=f"{source}-{name}-{seed}"):
                mlflow.log_params({"source": source, "model": name, "seed": seed, "sample": sample, **setting})
                mlflow.log_metrics({k.replace("p_at", "precision_at"): float(v) for k, v in m.items() if k != "seed"})
            print(f"  seed {seed}: F1 {m['f1']:.4f} PR-AUC {m['pr_auc']:.4f} FPR {m['fpr']:.5%} "
                  f"P@100 {m['p_at_100']:.3f} trees {m['trees']} {seconds:.0f}s", flush=True)
        total = sum(entry["gain"].values())
        entry["gain"] = {k: v / total for k, v in sorted(entry["gain"].items(), key=lambda kv: -kv[1])}
        scores[name] = entry
        if not sample:
            np.savez(models_dir / f"{source}-{name}-test_scores.npz", txn_id=data.ids[masks["test"]],
                     label=y["test"], day=test_day, **test_scores)
        del dtrain, d
    result["models"] = scores
    if ablation:  # keep the main run's own time and memory
        result = {**json.loads(out.read_text()), "models": scores, "ablation_seconds": time.time() - began}
        out.write_text(json.dumps(result, indent=1, default=float))
        print(f"{source}: ablation {result['ablation_seconds']:.0f}s -> {out}", flush=True)
        return
    result["seconds"] = time.time() - began
    result["peak_rss_gb"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / (1e9 if sys.platform == "darwin" else 1e6)
    out.write_text(json.dumps(result, indent=1, default=float))
    print(f"{source}: {result['seconds']:.0f}s, peak {result['peak_rss_gb']:.1f} GB -> {out}", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=SOURCES)
    ap.add_argument("--seeds", type=int, default=5)
    ap.add_argument("--sample", action="store_true")
    ap.add_argument("--ablation", action="store_true", help="only add the model without PageRank and components")
    args = ap.parse_args()
    mlflow.set_tracking_uri(f"sqlite:///{ROOT / 'mlflow.db'}")
    mlflow.set_experiment("aml-sample" if args.sample else "aml")
    for source in [args.source] if args.source else SOURCES:
        run(source, args.seeds, args.sample, args.ablation)


if __name__ == "__main__":
    main()

"""The registered model that batch and streaming scoring both load."""
import json

import mlflow
import numpy as np
import xgboost as xgb

from aml.common.spark import ROOT

mlflow.set_tracking_uri(f"sqlite:///{ROOT / 'mlflow.db'}")


def register(source, categories):
    """Register the graph model with the best validation PR-AUC and make it the champion."""
    runs = json.loads((ROOT / "docs" / f"results_{source}.json").read_text())["models"]["xgb_graph"]["runs"]
    best = max(runs, key=lambda r: r["val_pr_auc"])
    booster = xgb.Booster(model_file=ROOT / "data" / "models" / f"{source}-xgb_graph-{best['seed']}.json")
    mlflow.set_experiment("aml")
    with mlflow.start_run(run_name=f"{source}-registered"):
        info = mlflow.xgboost.log_model(
            booster, name="model", registered_model_name=f"aml_{source}", pip_requirements=[f"xgboost=={xgb.__version__}"],
            metadata={"categories": categories, "threshold": best["threshold"], "trees": best["trees"], "seed": best["seed"]})
    mlflow.MlflowClient().set_registered_model_alias(f"aml_{source}", "champion", info.registered_model_version)


class Scorer:
    def __init__(self, source):
        uri = f"models:/aml_{source}@champion"
        self.booster = mlflow.xgboost.load_model(uri)
        meta = mlflow.models.get_model_info(uri).metadata
        self.version = int(mlflow.MlflowClient().get_model_version_by_alias(f"aml_{source}", "champion").version)
        self.threshold, self.trees, self.categories = meta["threshold"], meta["trees"], meta["categories"]
        self.codes = {k: {v: i for i, v in enumerate(values)} for k, values in self.categories.items()}
        self.names, self.types = self.booster.feature_names, self.booster.feature_types

    def encode(self, rows):
        """Feature dicts to a matrix. Missing values and categories never seen in training become NaN."""
        X = np.full((len(rows), len(self.names)), np.nan, np.float32)
        for j, name in enumerate(self.names):
            codes = self.codes.get(name)
            values = [r[name] if codes is None else codes.get(r[name]) for r in rows]
            X[:, j] = [np.nan if v is None else v for v in values]
        return X

    def _predict(self, X, **kw):
        d = xgb.DMatrix(X, feature_names=self.names, feature_types=self.types, enable_categorical=True)
        return self.booster.predict(d, iteration_range=(0, self.trees), **kw)

    def score(self, X):
        return self._predict(X)

    def explain(self, X):
        """SHAP values in log-odds, one column per feature (exact TreeSHAP, built into XGBoost)."""
        return self._predict(X, pred_contribs=True)[:, :-1]

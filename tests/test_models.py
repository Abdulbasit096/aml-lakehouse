import numpy as np
import pytest

from aml.models.data import split_masks
from aml.models.metrics import best_threshold, budget_metrics, flag_metrics
from aml.models.rules import rules_fired, tune


def test_split_is_chronological_and_keeps_ties_together():
    t = np.random.default_rng(0).integers(0, 50, 1000)  # many ties
    m = split_masks(t, last_t=45)
    assert t[m["train"]].max() < t[m["val"]].min() and t[m["val"]].max() < t[m["test"]].min()
    assert t[m["test"]].max() < 45 <= t[m["tail"]].min()
    assert sum(x.sum() for x in m.values()) == 1000


def test_budget_precision_is_per_day_with_its_ceiling(monkeypatch):
    monkeypatch.setattr("aml.models.metrics.BUDGETS", (2,))
    day = np.array([0, 0, 0, 1, 1, 1])
    y = np.array([1, 0, 0, 1, 1, 1])
    score = np.array([0.9, 0.8, 0.1, 0.5, 0.2, 0.4])
    m = budget_metrics(y, score, day)
    assert m == pytest.approx({"p_at_2": 3 / 4, "recall_at_2": 3 / 4, "ceiling_at_2": 3 / 4})


def test_flag_metrics_and_threshold():
    y, s = np.array([0, 0, 1, 1]), np.array([0.1, 0.6, 0.5, 0.9])
    assert best_threshold(y, s) == 0.5
    m = flag_metrics(y, s >= 0.5)
    assert (m["f1"], m["fpr"], m["alerts"]) == (pytest.approx(0.8), 0.5, 3)


def test_rules_find_a_planted_pattern():
    rng = np.random.default_rng(0)
    amount, count = rng.uniform(0, 100, 5000), rng.integers(0, 20, 5000)
    flag = rng.random(5000) < 0.1
    y = ((amount > 90) & flag).astype(int)
    s = tune((amount, count, flag), y)
    assert flag_metrics(y, rules_fired((amount, count, flag), s["amount"], s["count"]) >= s["need"])["f1"] > 0.8


def test_bootstrap_gain_detects_a_better_model_and_not_an_equal_one():
    from aml.models.report import bootstrap_f1_gain

    y = np.array([1] * 100 + [0] * 900)
    good, poor = y.astype(bool)[None], (np.arange(1000) < 50)[None]
    low, high = bootstrap_f1_gain({"xgb_graph": good, "xgb_transaction": poor}, y)
    assert 0.2 < low < 1 / 3 < high < 0.5  # F1 1.0 against 2/3
    assert np.allclose(bootstrap_f1_gain({"xgb_graph": poor, "xgb_transaction": poor}, y), 0)


def test_top_per_day():
    from aml.serve.score import top_per_day

    picked, rank = top_per_day(np.array([0.1, 0.9, 0.5, 0.3, 0.2]), np.array([1, 1, 1, 2, 2]), 2)
    assert picked.tolist() == [1, 2, 3, 4] and rank.tolist() == [1, 2, 1, 2]

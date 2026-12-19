import numpy as np
import pytest

torch = pytest.importorskip("torch")
from aml.models.gnn import Net, before, network_edges, payment_inputs  # noqa: E402


def test_a_days_scores_ignore_that_day_and_later():
    rng = np.random.default_rng(0)
    src, dst, day = rng.integers(0, 30, 400), rng.integers(0, 30, 400), rng.integers(0, 6, 400)
    usd, kind = rng.uniform(1, 100, 400).astype(np.float32), rng.integers(0, 3, 400)
    changed = np.where(day >= 3, rng.permutation(dst), dst)  # rewire day 3 onwards only
    torch.manual_seed(0)
    net = Net(30, 6, 2).eval()
    payment = torch.zeros(5, 2)
    ask = torch.arange(5), torch.arange(5, 10)
    out = [net(*before(network_edges(src, d, day, usd, kind, 3), 3), *ask, payment) for d in (dst, changed)]
    assert torch.allclose(*out)
    assert not torch.allclose(*[net(*before(network_edges(src, d, day, usd, kind, 3), 5), *ask, payment) for d in (dst, changed)])


def test_payment_inputs_use_training_statistics_only():
    X = np.array([[0, 1.0], [1, 3.0], [1, np.nan], [0, 1e9]], np.float32)
    train = np.array([True, True, False, False])
    a = payment_inputs(X, ["c", "q"], train)
    X[3, 1] = 5
    b = payment_inputs(X, ["c", "q"], train)
    assert a.shape == (4, 4) and np.array_equal(a[:3], b[:3])

"""A small graph neural network on the same split, scored like the other models.

It sees the same transaction features as xgb_transaction, but learns its own description of
both accounts from the network instead of using the hand-made graph features.

Leakage rule: the payments of a day are scored with a network of earlier days only.

    uv run --group gnn python -m aml.models.gnn [--source NAME] [--seeds 3] [--epochs 80]
"""
import argparse
import json
import time

import numpy as np
import pandas as pd
import torch
from sklearn.metrics import average_precision_score
from torch import nn
from torch_geometric.nn import GINEConv

from aml.common.spark import ROOT
from aml.features.build import TRANSACTION_FEATURES
from aml.models.data import DAY, load, splits
from aml.models.metrics import best_threshold, evaluate, flag_metrics

HIDDEN, PATIENCE = 32, 12


def network_edges(src, dst, day, usd, kind, kinds):
    """One edge per (sender, receiver, day) without self transfers, sorted by day.

    Features: log of the payment count, total dollars, and count per payment type.
    """
    keep = src != dst
    df = pd.DataFrame({"src": src[keep], "dst": dst[keep], "day": day[keep], "n": 1.0, "usd": usd[keep]})
    for k in range(kinds):
        df[f"k{k}"] = (kind[keep] == k).astype(np.float32)
    df = df.groupby(["day", "src", "dst"], sort=True).sum().reset_index()
    attr = np.log1p(df.drop(columns=["day", "src", "dst"]).to_numpy(np.float32))
    return df["day"].to_numpy(), torch.tensor(df[["src", "dst"]].to_numpy().T), torch.tensor(attr / 10)  # a fixed scale: the largest value would come from the future


def before(edges, day):
    """The network as it stood at the end of the previous day, with the age of each edge added."""
    edge_day, index, attr = edges
    m = int(np.searchsorted(edge_day, day, side="left"))
    age = torch.tensor((day - edge_day[:m]) / 7, dtype=torch.float32)[:, None]
    return index[:, :m], torch.cat([attr[:m], age], 1)


def payment_inputs(X, types, train):
    """Categories as one-hot, numbers on a log scale and standardised with training statistics."""
    parts = []
    for j, kind in enumerate(types):
        v = X[:, j]
        if kind == "c":
            parts.append(np.eye(int(v.max()) + 1, dtype=np.float32)[v.astype(int)])
            continue
        missing = np.isnan(v)
        v = np.sign(v) * np.log1p(np.abs(v))
        mean, std = np.nanmean(v[train]), np.nanstd(v[train])
        parts.append(np.where(missing, 0, (v - mean) / max(std, 1e-6)).astype(np.float32)[:, None])
        if missing.any():
            parts.append(missing.astype(np.float32)[:, None])
    return np.concatenate(parts, 1)


class Net(nn.Module):
    """Two rounds of messages, with separate weights for money going out and coming in."""

    def __init__(self, nodes, edge_dim, payment_dim):
        super().__init__()
        self.nodes = nodes
        self.start = nn.Linear(2, HIDDEN)

        def conv():
            return GINEConv(nn.Sequential(nn.Linear(HIDDEN, HIDDEN), nn.ReLU()), edge_dim=edge_dim)

        self.along, self.against = nn.ModuleList([conv(), conv()]), nn.ModuleList([conv(), conv()])
        self.norms = nn.ModuleList([nn.LayerNorm(HIDDEN), nn.LayerNorm(HIDDEN)])
        self.head = nn.Sequential(nn.Linear(2 * HIDDEN + payment_dim, 128), nn.ReLU(), nn.Dropout(0.1), nn.Linear(128, 64), nn.ReLU(), nn.Linear(64, 1))

    def forward(self, index, attr, src, dst, payment):
        degree = torch.stack([torch.bincount(index[i], minlength=self.nodes) for i in (0, 1)], 1).float()
        h = self.start(torch.log1p(degree))
        for along, against, norm in zip(self.along, self.against, self.norms):
            h = norm(h + along(h, index, attr) + against(h, index.flip(0), attr))
        return self.head(torch.cat([h[src], h[dst], payment], 1)).squeeze(1)


def train_one(seed, net_args, edges, parts, y, pos_weight, epochs, device):
    """parts: {split: [(day, src, dst, payment inputs, row positions)]}. Returns scores per split."""
    torch.manual_seed(seed)
    net = Net(*net_args).to(device)
    optimizer = torch.optim.Adam(net.parameters(), lr=5e-3)
    loss_fn = nn.BCEWithLogitsLoss(pos_weight=torch.tensor(pos_weight, device=device))

    def logits(part):
        day, src, dst, payment, _ = part
        index, attr = before(edges, day)
        return net(index.to(device), attr.to(device), src.to(device), dst.to(device), payment.to(device))

    def scores(split):
        net.eval()
        with torch.no_grad():
            out = np.empty(len(y[split]), np.float32)
            for part in parts[split]:
                out[part[4]] = torch.sigmoid(logits(part)).cpu().numpy()
        return out

    best, state, waited = -1.0, None, 0
    rng = np.random.default_rng(seed)
    for epoch in range(epochs):
        net.train()
        for i in rng.permutation(len(parts["train"])):
            part = parts["train"][i]
            optimizer.zero_grad()
            loss_fn(logits(part), torch.tensor(y["train"][part[4]], dtype=torch.float32, device=device)).backward()
            nn.utils.clip_grad_norm_(net.parameters(), 1.0)
            optimizer.step()
        val = average_precision_score(y["val"], scores("val"))
        if epoch % 10 == 0:
            print(f"    epoch {epoch}: validation PR-AUC {val:.4f}", flush=True)
        if val > best:
            best, waited, best_epoch = val, 0, epoch
            state = {k: v.detach().clone() for k, v in net.state_dict().items()}
        else:
            waited += 1
            if waited >= PATIENCE:
                break
    net.load_state_dict(state)
    return {s: scores(s) for s in parts if s != "train"}, best, best_epoch, net


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", default="amlworld_hi_small")
    ap.add_argument("--seeds", type=int, default=3)
    ap.add_argument("--epochs", type=int, default=80)
    ap.add_argument("--dry-run", action="store_true", help="do not save the results")
    args = ap.parse_args()
    began = time.time()
    device = "cuda" if torch.cuda.is_available() else "cpu"
    if device == "cpu":
        torch.set_num_threads(6)  # the physical cores of this machine

    data = load(args.source, with_accounts=True)
    masks = splits(args.source, data.t)
    day = data.t // DAY
    codes, names = pd.factorize(pd.concat(data.accounts, ignore_index=True))
    src, dst = codes[: len(day)], codes[len(day):]
    data.accounts = None
    kind = data.X[:, data.names.index("payment_type")]
    edges = network_edges(src, dst, day, data.X[:, data.names.index("amount_usd")], kind, int(kind.max()) + 1)
    cols = data.columns(TRANSACTION_FEATURES)
    inputs = payment_inputs(data.X[:, cols], [data.types[c] for c in cols], masks["train"])
    data.X = None

    parts, y = {}, {}
    for split, mask in masks.items():
        if not mask.any():
            continue
        rows, y[split] = np.flatnonzero(mask), data.y[mask]
        parts[split] = [(d, torch.tensor(src[rows[at]]), torch.tensor(dst[rows[at]]), torch.tensor(inputs[rows[at]]), at)
                        for d in np.unique(day[rows]) for at in [np.flatnonzero(day[rows] == d)]]
    net_args = (len(names), edges[2].shape[1] + 1, inputs.shape[1])
    pos_weight = float((y["train"] == 0).sum() / y["train"].sum()) ** 0.5
    print(f"{args.source}: {len(names):,} accounts, {edges[1].shape[1]:,} network edges, {inputs.shape[1]} payment inputs, "
          f"{device}, loaded in {time.time() - began:.0f}s", flush=True)

    runs, saved, test_day = [], {}, day[masks["test"]]
    for seed in range(1, args.seeds + 1):
        start = time.time()
        score, val, epoch, net = train_one(seed, net_args, edges, parts, y, pos_weight, args.epochs, device)
        threshold = best_threshold(y["val"], score["val"])
        m = evaluate(y["test"], score["test"], threshold, test_day)
        m |= {"seed": seed, "train_seconds": time.time() - start, "epochs": epoch + 1, "val_pr_auc": val, "threshold": float(threshold)}
        if "tail" in score:
            m["tail_f1"] = flag_metrics(y["tail"], score["tail"] >= threshold)["f1"]
        runs.append(m)
        saved[f"seed_{seed}"] = score["test"]
        print(f"  seed {seed}: F1 {m['f1']:.4f} PR-AUC {m['pr_auc']:.4f} FPR {m['fpr']:.5%} P@100 {m['p_at_100']:.3f} "
              f"best epoch {epoch} {m['train_seconds']:.0f}s", flush=True)
    if args.dry_run:
        return
    np.savez(ROOT / "data" / "models" / f"{args.source}-gnn-test_scores.npz", txn_id=data.ids[masks["test"]], label=y["test"], day=test_day, **saved)
    path = ROOT / "docs" / f"results_{args.source}.json"
    result = json.loads(path.read_text())
    result["models"]["gnn"] = {"setting": {"hidden": HIDDEN, "layers": 2, "device": device, "class_weight": pos_weight}, "runs": runs}
    path.write_text(json.dumps(result, indent=1, default=float))
    print(f"total {time.time() - began:.0f}s -> {path}")


if __name__ == "__main__":
    main()

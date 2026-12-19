"""Features for a stream of payments, equal to the batch features in aml.features.build.

Keeps each account's recent history in memory. PageRank and components are recomputed
when a new day starts, from edges up to the end of the previous day. Payments must arrive
in time order. Those sharing a timestamp are held back so that they cannot see each other.

ponytail: state lives in one Python process and is rebuilt from silver at start-up. Move it
to a keyed Spark state store if one process cannot keep up.
"""
import math
from datetime import datetime, timezone

import numpy as np
from scipy.sparse import coo_matrix
from scipy.sparse.csgraph import connected_components

from aml.features.build import DAY, FAN_WINDOWS, HUB_CAP, WINDOWS
from aml.features.snapshots import pagerank


class Flow:
    """One account's payments in one direction, with running totals for each window."""

    __slots__ = ("events", "windows")

    def __init__(self, lengths):
        self.events = []  # (t, cents, counterparty or None for a self transfer)
        # per window: [seconds, index of first event inside, count, cents, edges, {counterparty: edges}]
        self.windows = [[s, 0, 0, 0, 0, {}] for s in lengths]

    def add(self, t, cents, other):
        self.events.append((t, cents, other))
        for w in self.windows:
            w[2] += 1
            w[3] += cents
            if other is not None:
                w[4] += 1
                w[5][other] = w[5].get(other, 0) + 1

    def expire(self, t):
        for w in self.windows:
            while w[1] < len(self.events) and self.events[w[1]][0] < t - w[0]:
                _, cents, other = self.events[w[1]]
                w[1] += 1
                w[2] -= 1
                w[3] -= cents
                if other is not None:
                    w[4] -= 1
                    if w[5][other] == 1:
                        del w[5][other]
                    else:
                        w[5][other] -= 1
        old = min(w[1] for w in self.windows)
        if old > 64 and old * 2 > len(self.events):
            del self.events[:old]
            for w in self.windows:
                w[1] -= old


class LiveFeatures:
    def __init__(self, hub_cap=HUB_CAP):
        self.hub_cap = hub_cap
        self.out, self.into = {}, {}  # account -> Flow
        self.sent = {}  # account -> [count, cents, last time], over all history
        self.cycle_out, self.cycle_in = {}, {}  # account -> [(t, other)] for edges under the hub cap
        self.pending, self.pending_t = [], -1
        self.keep_from = -math.inf  # no window reaches payments before this time
        self.codes, self.pairs, self.src, self.dst = {}, set(), [], []
        self.day, self.rank, self.component, self.size = None, np.empty(0), np.empty(0, int), np.empty(0, int)

    # --- history -------------------------------------------------------------
    def _flush(self):
        for t, a, b, cents, in_cycles in self.pending:
            real = a != b
            recent = t >= self.keep_from
            if recent:
                if a not in self.out:
                    self.out[a] = Flow(WINDOWS.values())
                self.out[a].add(t, cents, b if real else None)
            s = self.sent.setdefault(a, [0, 0, 0])
            s[0] += 1
            s[1] += cents
            s[2] = t
            if not real:
                continue
            if recent:
                if b not in self.into:
                    self.into[b] = Flow(FAN_WINDOWS.values())
                self.into[b].add(t, cents, a)
            if in_cycles:
                self.cycle_out.setdefault(a, []).append((t, b))
                self.cycle_in.setdefault(b, []).append((t, a))
            pair = (self.codes.setdefault(a, len(self.codes)), self.codes.setdefault(b, len(self.codes)))
            if pair not in self.pairs:
                self.pairs.add(pair)
                self.src.append(pair[0])
                self.dst.append(pair[1])
        self.pending = []

    def _advance(self, t):
        if t < self.pending_t:
            raise ValueError(f"payment at {t} arrived after one at {self.pending_t}")
        if t > self.pending_t:
            self._flush()
            self.pending_t = t

    def _totals(self, flows, account, t, secs):
        """(count, cents, edges, distinct counterparties) in [t - secs, t)."""
        flow = flows.get(account)
        if flow is None:
            return 0, 0, 0, 0
        flow.expire(t)
        w = next(w for w in flow.windows if w[0] == secs)
        return w[2], w[3], w[4], len(w[5])

    def _under_cap(self, a, b, t):
        return a != b and self._totals(self.out, a, t, DAY)[2] <= self.hub_cap and self._totals(self.into, b, t, DAY)[2] <= self.hub_cap

    def seed(self, payments, start):
        """Load past payments (t, sender, receiver, amount_usd), in time order, without scoring them."""
        # The hub cap looks one day back from payments that are themselves up to a day old.
        self.keep_from = start - max(*WINDOWS.values(), 2 * DAY)
        for t, a, b, amount in payments:
            self._advance(t)
            if t // DAY == start // DAY:  # start is mid-day: the snapshot must not see this day
                self._start_day(t)
            self.pending.append((t, a, b, math.floor(amount * 100 + 0.5), t >= start - DAY and self._under_cap(a, b, t)))

    # --- graph ---------------------------------------------------------------
    def _start_day(self, t):
        if t // DAY != self.day:
            self._snapshot()
            self.day = t // DAY

    def _snapshot(self):
        n = len(self.codes)
        if n:
            s, d = np.array(self.src), np.array(self.dst)
            self.rank = pagerank(s, d, n)
            self.component = connected_components(coo_matrix((np.ones(len(s), np.int8), (s, d)), shape=(n, n)), directed=False)[1]
            self.size = np.bincount(self.component)

    def _graph_position(self, account):
        code = self.codes.get(account, -1)
        if not 0 <= code < len(self.rank):  # not in the graph by the end of the previous day
            return 0.0, 0, None
        c = self.component[code]
        return float(self.rank[code]), int(self.size[c]), c

    def _recent(self, edges, account, oldest):
        found = edges.get(account)
        if not found:
            return []
        if found[0][0] < oldest:
            found[:] = [e for e in found if e[0] >= oldest]
        return found

    def _cycles(self, a, b, t):
        """Time-ordered paths b -> ... -> a inside [t - 1 day, t), of 1, 2 and 3 payments."""
        last_leg = {}
        for s, d in self._recent(self.cycle_in, a, t - DAY):
            last_leg.setdefault(d, []).append(s)
        if not last_leg:
            return 0, 0, 0
        two, three, four = len(last_leg.get(b, ())), 0, 0
        for t1, c in self._recent(self.cycle_out, b, t - DAY):
            if c == a:
                continue
            three += sum(s > t1 for s in last_leg.get(c, ()))
            for t2, d in self._recent(self.cycle_out, c, t - DAY):
                if t2 > t1 and d != a and d != b and d in last_leg:
                    four += sum(s > t2 for s in last_leg[d])
        return two, three, four

    # --- scoring -------------------------------------------------------------
    def features(self, p):
        """Features of one payment, given as a dict with the silver columns. Then remember it."""
        t, a, b, amount = p["t"], p["from_account"], p["to_account"], p["amount_usd"]
        self._advance(t)
        self._start_day(t)

        f = {k: p[k] for k in ("amount_usd", "log_amount", "payment_type", "currency_paid", "currency_received", "is_cross_currency",
                               "is_cross_border", "is_high_risk_location", "sender_location", "receiver_location")}
        f["is_self"] = a == b
        f["hour"] = datetime.fromtimestamp(t, timezone.utc).hour
        for w, s in WINDOWS.items():
            n, cents, _, _ = self._totals(self.out, a, t, s)
            f[f"sent_count_{w}"], f[f"sent_usd_{w}"] = n, cents / 100
        n, cents, last = self.sent.get(a, (0, 0, None))
        f["secs_since_last_sent"] = None if last is None else t - last
        f["amount_vs_sender_mean"] = amount / (cents / 100 / n) if cents else None
        for side, account in (("from", a), ("to", b)):
            for w, s in FAN_WINDOWS.items():
                _, cents, edges, senders = self._totals(self.into, account, t, s)
                f[f"{side}_in_degree_{w}"], f[f"{side}_in_usd_{w}"], f[f"{side}_fan_in_{w}"] = edges, cents / 100, senders
                _, _, f[f"{side}_out_degree_{w}"], f[f"{side}_fan_out_{w}"] = self._totals(self.out, account, t, s)
        in_cycles = a != b and f["from_out_degree_1d"] <= self.hub_cap and f["to_in_degree_1d"] <= self.hub_cap
        f["cycles_2"], f["cycles_3"], f["cycles_4"] = self._cycles(a, b, t) if in_cycles else (0, 0, 0)
        f["from_pagerank"], f["from_component_size"], ca = self._graph_position(a)
        f["to_pagerank"], f["to_component_size"], cb = self._graph_position(b)
        f["same_component"] = ca is not None and ca == cb
        self.pending.append((t, a, b, math.floor(amount * 100 + 0.5), in_cycles))
        return f

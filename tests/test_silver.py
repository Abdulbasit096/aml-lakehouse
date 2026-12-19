from aml.clean.silver import to_silver
from aml.ingest.bronze import SOURCES

GOOD = ("2022/09/01 00:20", "010", "A", "020", "B", "85.0", "US Dollar", "100.0", "Euro", "Wire", "1")


def variant(**kw):
    cols = SOURCES["amlworld_hi_small"][2]
    return tuple({**dict(zip(cols, GOOD)), **kw}[c] for c in cols)


def test_dedup_quarantine_and_usd(spark):
    rows = [
        GOOD, GOOD,  # exact duplicate
        variant(timestamp="nonsense"), variant(from_account=None), variant(amount_paid="-5"),
        variant(amount_paid="abc"), variant(payment_currency="Doubloon"), variant(is_laundering="maybe"),
        variant(payment_format=None),  # kept, as "unknown"
        variant(to_bank="010", to_account="A"),  # self transfer
    ]
    cols = SOURCES["amlworld_hi_small"][2]
    good, bad, deduped = to_silver(spark.createDataFrame(rows, ", ".join(f"{c} string" for c in cols)), "amlworld_hi_small")
    good, bad = good.collect(), bad.collect()
    assert deduped.count() == len(good) + len(bad) == 9
    assert sorted(r.reason for r in bad) == ["bad amount", "bad amount", "bad label", "bad timestamp", "missing account", "unknown currency"]
    assert sum(r.is_self for r in good) == 1
    assert {r.payment_type for r in good} == {"wire", "unknown"}
    r = next(r for r in good if r.payment_type == "wire" and not r.is_self)
    assert (r.from_account, r.to_account, r.is_cross_currency, r.is_cross_border, r.label) == ("010_A", "020_B", True, None, 1)
    assert abs(r.amount_usd - 117.178) < 0.01

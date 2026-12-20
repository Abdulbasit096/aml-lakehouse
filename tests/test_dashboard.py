from aml.features.build import GRAPH_FEATURES, TRANSACTION_FEATURES
from aml.serve.dashboard import LABELS


def test_every_feature_has_its_own_plain_name():
    assert set(LABELS) == set(TRANSACTION_FEATURES + GRAPH_FEATURES)
    assert len(set(LABELS.values())) == len(LABELS)
    assert not any("'" in v for v in LABELS.values())  # they are written into SQL

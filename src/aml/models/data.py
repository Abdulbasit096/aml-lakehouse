"""Gold features to arrays, and the chronological split."""
from dataclasses import dataclass
from urllib.parse import unquote, urlparse

import numpy as np
import pyarrow.dataset as ds
import pyarrow.types as pt
from pyspark.sql import functions as F

from aml.common.spark import get_spark, table_path
from aml.features.build import GRAPH_FEATURES, TRANSACTION_FEATURES

# From Sept 11 HI-Small has only 1,108 rows, 59% of them illicit: the simulator finishing
# its laundering schemes after normal payments stop. They are scored separately.
LAST_DAY = {"amlworld_hi_small": "2022-09-10"}
DAY = 86400


@dataclass
class Data:
    X: np.ndarray  # float32, categories as integer codes
    names: list
    types: list  # "c" or "q", as XGBoost expects
    y: np.ndarray
    t: np.ndarray
    ids: np.ndarray
    categories: dict  # text feature -> its values, in code order
    accounts: list = None  # sender and receiver, when asked for

    def columns(self, wanted):
        """Positions of the wanted features, leaving out any that never vary in this dataset."""
        return [i for i, n in enumerate(self.names) if n in wanted]


def split_masks(t, last_t=None):
    """60 / 20 / 20 by time. Rows sharing a timestamp stay together. The tail is in no split."""
    main = np.ones(len(t), bool) if last_t is None else t < last_t
    a, b = np.quantile(t[main], [0.6, 0.8], method="higher")
    return {"train": main & (t < a), "val": main & (t >= a) & (t < b), "test": main & (t >= b), "tail": ~main}


def load(source, with_accounts=False):
    spark = get_spark("export")
    files = sorted(unquote(urlparse(f).path) for f in spark.read.format("delta").load(table_path("gold", "features"))
             .where(F.col("source") == source).inputFiles())
    spark.stop()
    data = ds.dataset(files, format="parquet")
    n = data.count_rows()

    def column(name):
        return data.to_table(columns=[name]).column(0).combine_chunks()

    wanted = TRANSACTION_FEATURES + GRAPH_FEATURES
    X, names, types, categories = np.empty((n, len(wanted)), np.float32), [], [], {}
    for name in wanted:
        col = column(name)
        if pt.is_string(col.type):
            values = np.array(col.to_pandas())
            labels, codes = np.unique(values.astype(str), return_inverse=True)
            categories[name] = labels.tolist()
            x, kind = codes.astype(np.float32), "c"
        else:
            x, kind = col.to_pandas().to_numpy(dtype=np.float32, na_value=np.nan), "q"
        if np.isnan(x).all() or np.nanmin(x) == np.nanmax(x):
            continue
        X[:, len(names)] = x
        names.append(name)
        types.append(kind)
    accounts = [column(c).to_pandas() for c in ("from_account", "to_account")] if with_accounts else None
    return Data(X[:, : len(names)], names, types, column("label").to_numpy().astype(np.int8),
                column("t").to_numpy(), column("txn_id").to_numpy(), categories, accounts)


def splits(source, t):
    last = LAST_DAY.get(source)
    return split_masks(t, None if last is None else np.datetime64(last, "s").astype("int64") + DAY)

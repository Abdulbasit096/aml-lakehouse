"""Create the Superset dashboard through its REST API. Running it again replaces the old one.

    make dashboard    # needs make services and make thrift running
"""
import json
import os

import requests

URL = os.environ.get("SUPERSET_URL", "http://localhost:8088")
TITLE = "AML alerts"

# Plain names for analysts. The tables keep the code names.
LABELS = {
    "amount_usd": "Amount (USD)", "log_amount": "Amount (log scale)", "hour": "Hour of day", "payment_type": "Payment type",
    "currency_paid": "Currency paid", "currency_received": "Currency received",
    "sender_location": "Sender: location", "receiver_location": "Receiver: location",
    "is_cross_currency": "Cross-currency (1 = yes)", "is_cross_border": "Cross-border (1 = yes)",
    "is_high_risk_location": "High-risk location (1 = yes)", "is_self": "Transfer to self (1 = yes)",
    "secs_since_last_sent": "Sender: seconds since last payment", "amount_vs_sender_mean": "Amount compared with sender average",
    "same_component": "Same connected group (1 = yes)",
    **{f"cycles_{n}": f"Loops of {n} payments closed" for n in (2, 3, 4)},
}
for _w, _time in (("1h", "1 hour"), ("1d", "24 hours"), ("7d", "7 days")):
    LABELS |= {f"sent_count_{_w}": f"Sender: payments made, {_time}", f"sent_usd_{_w}": f"Sender: USD paid, {_time}"}
for _side, _who in (("from", "Sender"), ("to", "Receiver")):
    LABELS |= {f"{_side}_pagerank": f"{_who}: importance (PageRank)", f"{_side}_component_size": f"{_who}: connected group size"}
    for _w, _time in (("1d", "24 hours"), ("7d", "7 days")):
        LABELS |= {f"{_side}_in_degree_{_w}": f"{_who}: payments received, {_time}", f"{_side}_in_usd_{_w}": f"{_who}: USD received, {_time}",
                   f"{_side}_out_degree_{_w}": f"{_who}: payments to others, {_time}",
                   f"{_side}_fan_in_{_w}": f"{_who}: different payers, {_time}", f"{_side}_fan_out_{_w}": f"{_who}: different payees, {_time}"}
FACTORS = ("(select source, txn_id, place, value, contribution, case feature "
           + " ".join(f"when '{k}' then '{v}'" for k, v in LABELS.items()) + " else feature end as feature from aml.alert_factors)")

DATASETS = {
    "aml_daily": """
        select a.source, a.day, a.alerts, a.illicit, a.illicit / a.alerts as precision_at_100, s.flagged
        from (select source, day, count(*) alerts, sum(label) illicit from aml.alerts group by source, day) a
        join (select source, day, sum(int(flagged)) flagged from aml.scores group by source, day) s
          on a.source = s.source and a.day = s.day""",
    "aml_alert_list": f"""
        select a.source, a.day, a.day_rank, a.score, a.amount_usd, a.payment_type, a.from_account, a.to_account,
               a.sender_location, a.receiver_location, coalesce(a.pattern, 'not recorded') as pattern, a.label as illicit, f.top_factors
        from aml.alerts a join (
          select source, txn_id, concat_ws('; ', transform(array_sort(collect_list(struct(place, feature, value))),
                 x -> concat(x.feature, ' = ', x.value))) top_factors
          from {FACTORS} where place <= 3 group by source, txn_id) f
        on a.source = f.source and a.txn_id = f.txn_id""",
    "aml_factors": f"select source, feature, place, contribution from {FACTORS} x",
}


def metric(sql, label):
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label, "optionName": f"metric_{label}"}


def bars(x, metrics, **kw):
    return {"viz_type": "echarts_timeseries_bar", "x_axis": x, "metrics": metrics, "groupby": [], "row_limit": 1000,
            "x_axis_sort_asc": True, **kw}


# title, dataset, width of 12, height, settings
CHARTS = [
    ("Illicit payments among each day's 100 alerts", "aml_daily", 6, 50, bars("day", [metric("sum(illicit)", "Illicit alerts")], time_grain_sqla="P1D", groupby=["source"], stack="Stack")),
    ("Payments above the model threshold per day", "aml_daily", 6, 50, bars("day", [metric("sum(flagged)", "Flagged payments")], time_grain_sqla="P1D", groupby=["source"], stack="Stack")),
    ("What drives the alerts: how often each feature is a top-5 factor", "aml_factors", 6, 60, bars("feature", [metric("count(*)", "Alerts")], orientation="horizontal", x_axis_sort="Alerts", row_limit=15)),
    ("Illicit alerts by laundering pattern", "aml_alert_list", 6, 60, bars("pattern", [metric("sum(illicit)", "Illicit alerts")], orientation="horizontal", x_axis_sort="Illicit alerts", row_limit=20,
        adhoc_filters=[{"expressionType": "SQL", "clause": "WHERE", "sqlExpression": "illicit = 1"}])),
    ("Alerts by receiving region", "aml_alert_list", 12, 45, bars("receiver_location", [metric("count(*)", "Alerts")], x_axis_sort="Alerts", x_axis_sort_asc=False)),
    ("Alerts and their top three factors", "aml_alert_list", 12, 80, {
        "viz_type": "table", "query_mode": "raw", "row_limit": 10000, "server_pagination": False, "include_search": True,
        "all_columns": ["source", "day", "day_rank", "score", "top_factors", "amount_usd", "payment_type", "from_account", "to_account", "pattern", "illicit"],
        "order_by_cols": ['["day", true]', '["day_rank", true]'], "table_timestamp_format": "%Y-%m-%d",
        "column_config": {"score": {"d3NumberFormat": ".3f"}, "amount_usd": {"d3NumberFormat": ",.0f"}}}),
]


class Superset:
    def __init__(self):
        self.http = requests.Session()
        token = self.call("post", "security/login", {"username": "admin", "password": os.environ["SUPERSET_ADMIN_PASSWORD"],
                                                     "provider": "db", "refresh": False})["access_token"]
        self.http.headers["Authorization"] = f"Bearer {token}"
        self.http.headers["X-CSRFToken"] = self.call("get", "security/csrf_token/")["result"]
        self.http.headers["Referer"] = URL

    def call(self, method, path, body=None):
        r = self.http.request(method, f"{URL}/api/v1/{path}", json=body, timeout=300)
        if not r.ok:
            raise RuntimeError(f"{method} {path}: {r.status_code} {r.text[:500]}")
        return r.json()

    def replace(self, kind, name_field, name, body):
        """Delete objects of this name made by an earlier run, then create a new one."""
        q = f"(filters:!((col:{name_field},opr:eq,value:'{name.replace(chr(39), '!' + chr(39))}')))"
        for old in self.call("get", f"{kind}/?q={requests.utils.quote(q)}")["result"]:
            self.call("delete", f"{kind}/{old['id']}")
        return self.call("post", f"{kind}/", {name_field: name, **body})["id"]


def main():
    s = Superset()
    found = s.call("get", "database/?q=" + requests.utils.quote("(filters:!((col:database_name,opr:eq,value:'AML lakehouse')))"))["result"]
    database = found[0]["id"] if found else s.call("post", "database/", {
        "database_name": "AML lakehouse", "sqlalchemy_uri": "hive://superset@host.docker.internal:10000/aml", "expose_in_sqllab": True})["id"]

    dashboard = s.replace("dashboard", "dashboard_title", TITLE, {"published": True})
    chart_ids = []
    datasets = {}
    for name, sql in DATASETS.items():
        datasets[name] = s.replace("dataset", "table_name", name, {"database": database, "schema": "aml", "sql": sql})
    for title, dataset, _, _, params in CHARTS:
        ds = datasets[dataset]
        params = {"adhoc_filters": [], **params, "datasource": f"{ds}__table"}
        chart_ids.append(s.replace("chart", "slice_name", title, {
            "viz_type": params["viz_type"], "datasource_id": ds, "datasource_type": "table",
            "params": json.dumps(params), "dashboards": [dashboard]}))

    layout = {"DASHBOARD_VERSION_KEY": "v2", "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
              "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
              "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": TITLE}}}
    used = 12
    for i, ((title, _, width, height, _), chart) in enumerate(zip(CHARTS, chart_ids)):
        if used + width > 12:
            row, used = f"ROW-{i}", 0
            layout[row] = {"type": "ROW", "id": row, "children": [], "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"}}
            layout["GRID_ID"]["children"].append(row)
        used += width
        layout[row]["children"].append(f"CHART-{i}")
        layout[f"CHART-{i}"] = {"type": "CHART", "id": f"CHART-{i}", "children": [], "parents": ["ROOT_ID", "GRID_ID", row],
                                "meta": {"chartId": chart, "width": width, "height": height, "sliceName": title}}
    source_filter = {
        "id": "NATIVE_FILTER-source", "name": "Dataset", "filterType": "filter_select", "type": "NATIVE_FILTER",
        "targets": [{"datasetId": d, "column": {"name": "source"}} for d in datasets.values()][:1],
        "scope": {"rootPath": ["ROOT_ID"], "excluded": []}, "cascadeParentIds": [], 
        # One dataset at a time: their dates are months apart, so a shared time axis is unreadable.
        "defaultDataMask": {"filterState": {"value": ["samld"], "label": "samld"},
                            "extraFormData": {"filters": [{"col": "source", "op": "IN", "val": ["samld"]}]}},
        "controlValues": {"multiSelect": False, "enableEmptyFilter": True, "inverseSelection": False, "searchAllOptions": False}}
    s.call("put", f"dashboard/{dashboard}", {"position_json": json.dumps(layout), "json_metadata": json.dumps(
        {"native_filter_configuration": [source_filter], "cross_filters_enabled": True, "positions": layout})})

    for title, chart in zip((c[0] for c in CHARTS), chart_ids):
        print(f"  chart {chart}: {title}")
    print(f"{URL}/superset/dashboard/{dashboard}/")


if __name__ == "__main__":
    main()

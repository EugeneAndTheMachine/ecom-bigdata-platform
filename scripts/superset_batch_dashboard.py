"""Create (or re-create) the batch-layer Superset dashboard through the REST API.

    python scripts/superset_batch_dashboard.py [--url http://localhost:8088]

Builds datasets on the two connections created by infra/superset/bootstrap.sh ("Lakehouse (Trino)"
for Bronze/Silver/Gold, "Realtime (ClickHouse)" for the speed layer), the charts below and one
dashboard laid out in rows. Re-running replaces the dashboard and its charts (matched by name), so
edits made in the UI to those charts are lost.
"""
from __future__ import annotations

import argparse
import http.cookiejar
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request

DASHBOARD = "E-commerce · Batch layer (Gold)"
NO_FILTER = {"time_range": "No filter", "adhoc_filters": []}


def metric(sql: str, label: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label}


def where(sql: str) -> list[dict]:
    return [{"expressionType": "SQL", "clause": "WHERE", "sqlExpression": sql}]


REVENUE = metric("SUM(revenue)", "Doanh thu (USD)")
ORDERS = metric("SUM(orders)", "Số đơn")
# reconciliation: only hours both layers fully cover (status ok/warn), see pipelines/batch/reconciliation.py
COVERED = "status IN ('ok', 'warn')"
BATCH = metric(f"SUM(CASE WHEN {COVERED} THEN batch_value END)", "Batch (Silver)")
STREAM = metric(f"SUM(CASE WHEN {COVERED} THEN stream_value END)", "Stream (ClickHouse)")
DIFF_PCT = metric(f"ROUND(100.0 * (SUM(CASE WHEN {COVERED} THEN batch_value END) - SUM(CASE WHEN {COVERED} "
                  f"THEN stream_value END)) / SUM(CASE WHEN {COVERED} THEN batch_value END), 2)", "Lệch (%)")
# business charts show the REES46 history timeline (2019-10..2020-04) only: the replay day sits on
# "now" and belongs to the reconciliation section, not to daily revenue
HISTORY = "< DATE '2021-01-01'"
# chaos bots get user_id >= 2e9 (services/clickstream-producer/producer/chaos.py): the ground truth
BOT_ID = "user_id >= 2000000000"

# (name, dataset "schema.table", viz_type, params, width 1-12, height)
CHARTS: list[tuple[str, str, str, dict, int, int]] = [
    ("Doanh thu", "gold.mart_daily_sales", "big_number_total",
     {"metric": REVENUE, "y_axis_format": ",.0f", "adhoc_filters": where(f"date_day {HISTORY}")}, 4, 30),
    # order counts come from fact_orders: mart_daily_sales is per category x brand, so an order
    # with items in two categories would be counted twice there
    ("Số đơn hàng", "gold.fact_orders", "big_number_total",
     {"metric": metric("COUNT(*)", "Số đơn"), "y_axis_format": ",d",
      "adhoc_filters": where(f"order_date {HISTORY}")}, 4, 30),
    ("Giá trị đơn trung bình (AOV)", "gold.fact_orders", "big_number_total",
     {"metric": metric("SUM(revenue) / COUNT(*)", "AOV (USD)"), "y_axis_format": ",.2f",
      "adhoc_filters": where(f"order_date {HISTORY}")}, 4, 30),
    ("Doanh thu theo ngày", "gold.mart_daily_sales", "echarts_timeseries_bar",
     {"x_axis": "date_day", "time_grain_sqla": "P1D", "metrics": [REVENUE], "groupby": [],
      "x_axis_time_format": "%d/%m/%Y", "y_axis_format": ",.0f", "show_value": True,
      "row_limit": 1000, "adhoc_filters": where(f"date_day {HISTORY}")}, 6, 50),
    # horizontal bars are drawn bottom-up: ascending puts the largest category on top
    ("Doanh thu theo danh mục (top 10)", "gold.mart_daily_sales", "echarts_timeseries_bar",
     {"x_axis": "category_l1", "metrics": [REVENUE], "groupby": [], "x_axis_sort": "Doanh thu (USD)",
      "x_axis_sort_asc": True, "row_limit": 10, "y_axis_format": ",.0f",
      "orientation": "horizontal", "adhoc_filters": where(f"date_day {HISTORY}")}, 6, 50),
    ("Top 10 brand theo doanh thu", "gold.mart_daily_sales", "table",
     {"query_mode": "aggregate", "groupby": ["brand"], "metrics": [REVENUE, ORDERS,
      metric("SUM(revenue) / SUM(orders)", "AOV (USD)")], "timeseries_limit_metric": REVENUE,
      "order_desc": True, "row_limit": 10, "adhoc_filters": where(f"date_day {HISTORY}")}, 6, 50),
    ("Chuyển đổi theo phiên, theo danh mục", "gold.mart_funnel_daily", "table",
     {"query_mode": "aggregate", "groupby": ["category_l1"],
      "metrics": [metric("SUM(sessions)", "Phiên"),
                  metric("ROUND(100.0 * SUM(converted_sessions) / SUM(sessions), 2)", "Phiên có mua (%)"),
                  metric("ROUND(100.0 * SUM(abandoned_sessions) / NULLIF(SUM(sessions_with_cart), 0), 2)",
                         "Bỏ giỏ (%)")],
      "timeseries_limit_metric": metric("SUM(sessions)", "Phiên"), "order_desc": True, "row_limit": 15,
      "adhoc_filters": where(f"date_day {HISTORY}")}, 6, 50),
    ("Tác động thay đổi giá lên conversion (SCD2)", "gold.mart_price_changes", "table",
     {"query_mode": "aggregate", "groupby": ["change_bucket"],
      "metrics": [metric("COUNT(*)", "Lần đổi giá"),
                  metric("ROUND(100 * AVG(conv_before), 3)", "Conv. trước (%)"),
                  metric("ROUND(100 * AVG(conv_after), 3)", "Conv. sau (%)")],
      "timeseries_limit_metric": metric("COUNT(*)", "Lần đổi giá"), "order_desc": True,
      "row_limit": 20, "adhoc_filters": where(f"CAST(changed_at AS DATE) {HISTORY}")}, 6, 50),
    ("Kiểm tra chất lượng dữ liệu (DQ gate)", "silver.dq_results", "table",
     {"query_mode": "raw", "all_columns": ["run_date", "check_name", "failed_rows", "total_rows"],
      "order_by_cols": [json.dumps(["run_date", False])], "row_limit": 100}, 6, 50),
    # --- speed layer (ClickHouse, "ch:" prefix) and batch-vs-stream reconciliation ---------------
    ("Cảnh báo bỏ giỏ (Q3)", "ch:realtime.rt_cart_abandon", "big_number_total",
     {"metric": metric("uniqExact(user_session)", "Phiên bỏ giỏ"), "y_axis_format": ",d"}, 4, 30),
    ("User bị gắn cờ bot (Q4)", "ch:realtime.rt_bot_alerts", "big_number_total",
     {"metric": metric("uniqExact(user_id)", "User bị gắn cờ"), "y_axis_format": ",d"}, 4, 30),
    ("Precision phát hiện bot (so với chaos)", "ch:realtime.rt_bot_alerts", "big_number_total",
     {"metric": metric(f"uniqExactIf(user_id, {BOT_ID}) / uniqExact(user_id)", "Precision"),
      "y_axis_format": ".1%"}, 4, 30),
    ("Đối soát batch ↔ stream theo chỉ số", "gold.mart_reconciliation", "table",
     {"query_mode": "aggregate", "groupby": ["check_date", "metric"],
      "metrics": [BATCH, STREAM,
                  DIFF_PCT,
                  metric(f"COUNT_IF({COVERED})", "Giờ so sánh"),
                  metric(f"COUNT_IF(NOT {COVERED})", "Giờ loại ra"),
                  metric(f"SUM(CASE WHEN {COVERED} THEN late_events END)", "Event trễ (batch)")],
      "order_desc": True, "row_limit": 50}, 7, 50),
    ("Độ lệch batch ↔ stream (%) theo chỉ số", "gold.mart_reconciliation", "echarts_timeseries_bar",
     {"x_axis": "metric", "metrics": [DIFF_PCT], "groupby": [], "x_axis_sort": "Lệch (%)",
      "x_axis_sort_asc": False, "show_value": True, "y_axis_format": ".2f", "row_limit": 10}, 5, 50),
]


class Client:
    def __init__(self, base: str, user: str, password: str):
        self.base = base.rstrip("/")
        self.opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
        self.token = self.call("POST", "/api/v1/security/login",
                               {"username": user, "password": password, "provider": "db"})["access_token"]
        self.csrf = self.call("GET", "/api/v1/security/csrf_token/")["result"]

    def call(self, method: str, path: str, body: dict | None = None) -> dict:
        req = urllib.request.Request(self.base + path, method=method,
                                     data=json.dumps(body).encode() if body is not None else None)
        req.add_header("Content-Type", "application/json")
        req.add_header("Referer", self.base)
        if getattr(self, "token", None):
            req.add_header("Authorization", f"Bearer {self.token}")
        if getattr(self, "csrf", None):
            req.add_header("X-CSRFToken", self.csrf)
        try:
            with self.opener.open(req) as resp:
                raw = resp.read()
        except urllib.error.HTTPError as exc:
            raise SystemExit(f"{method} {path} -> {exc.code}: {exc.read().decode()[:400]}") from None
        return json.loads(raw) if raw else {}

    def list_all(self, resource: str) -> list[dict]:
        q = urllib.parse.quote("(page_size:100)")
        return self.call("GET", f"/api/v1/{resource}/?q={q}")["result"]


def ensure_dataset(c: Client, db_ids: dict[str, int], fqn: str, existing: list[dict]) -> int:
    """fqn = 'schema.table' on Trino, or 'ch:schema.table' on ClickHouse."""
    backend, _, name = fqn.rpartition(":")
    db_id = db_ids["clickhousedb" if backend == "ch" else "trino"]
    schema, table = name.split(".")
    for d in existing:
        if d["table_name"] == table and d.get("schema") == schema and d.get("database", {}).get("id", db_id) == db_id:
            return d["id"]
    ds_id = c.call("POST", "/api/v1/dataset/", {"database": db_id, "schema": schema, "table_name": table})["id"]
    existing.append({"id": ds_id, "table_name": table, "schema": schema, "database": {"id": db_id}})
    return ds_id


def layout(chart_ids: list[tuple[int, int, int]]) -> dict:
    """position_json: rows of charts whose widths add up to 12."""
    pos = {"DASHBOARD_VERSION_KEY": "v2",
           "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
           "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]}}
    row, used, n = None, 12, 0
    for chart_id, width, height in chart_ids:
        if used + width > 12:
            n += 1
            row = f"ROW-{n}"
            pos[row] = {"type": "ROW", "id": row, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                        "meta": {"background": "BACKGROUND_TRANSPARENT"}}
            pos["GRID_ID"]["children"].append(row)
            used = 0
        key = f"CHART-{chart_id}"
        pos[key] = {"type": "CHART", "id": key, "children": [], "parents": ["ROOT_ID", "GRID_ID", row],
                    "meta": {"chartId": chart_id, "width": width, "height": height}}
        pos[row]["children"].append(key)
        used += width
    return pos


def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8")  # Windows consoles default to cp1252: Vietnamese chart names
    p = argparse.ArgumentParser()
    p.add_argument("--url", default=f"http://localhost:{os.getenv('SUPERSET_PORT', '8088')}")
    p.add_argument("--user", default=os.getenv("SUPERSET_ADMIN_USER", "admin"))
    p.add_argument("--password", default=os.getenv("SUPERSET_ADMIN_PASSWORD", "admin123"))
    a = p.parse_args()
    c = Client(a.url, a.user, a.password)

    db_ids = {d["backend"]: d["id"] for d in c.list_all("database")}
    names = {name for name, *_ in CHARTS}
    for d in c.list_all("dashboard"):
        if d["dashboard_title"] == DASHBOARD:
            c.call("DELETE", f"/api/v1/dashboard/{d['id']}")
    for ch in c.list_all("chart"):
        if ch["slice_name"] in names:
            c.call("DELETE", f"/api/v1/chart/{ch['id']}")

    datasets = c.list_all("dataset")
    created: list[tuple[int, int, int]] = []
    for name, fqn, viz, params, width, height in CHARTS:
        ds_id = ensure_dataset(c, db_ids, fqn, datasets)
        form = {"viz_type": viz, "datasource": f"{ds_id}__table", **NO_FILTER, **params}
        chart_id = c.call("POST", "/api/v1/chart/", {
            "slice_name": name, "viz_type": viz, "datasource_id": ds_id, "datasource_type": "table",
            "params": json.dumps(form)})["id"]
        created.append((chart_id, width, height))
        print(f"chart {chart_id:>4}  {name}")

    dash_id = c.call("POST", "/api/v1/dashboard/", {
        "dashboard_title": DASHBOARD, "published": True,
        "position_json": json.dumps(layout(created))})["id"]
    for chart_id, *_ in created:
        c.call("PUT", f"/api/v1/chart/{chart_id}", {"dashboards": [dash_id]})
    print(f"dashboard {dash_id}: {a.url}/superset/dashboard/{dash_id}/")


if __name__ == "__main__":
    main()

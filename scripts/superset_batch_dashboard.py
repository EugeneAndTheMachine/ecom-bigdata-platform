"""Create (or re-create) the four Superset dashboards through the REST API.

    python scripts/superset_batch_dashboard.py [--url http://localhost:8088]

Builds datasets on the two connections created by infra/superset/bootstrap.sh ("Lakehouse (Trino)"
for Bronze/Silver/Gold, "Realtime (ClickHouse)" for the speed layer), the charts below and the
dashboards in PAGES, laid out in rows. Re-running replaces those dashboards and charts (matched by
name), so edits made in the UI to them are lost.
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

# title of the single dashboard earlier versions created; removed on re-run
OLD_DASHBOARD = "E-commerce · Batch layer (Gold)"
NO_FILTER = {"time_range": "No filter", "adhoc_filters": []}


def metric(sql: str, label: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label}


def where(sql: str) -> list[dict]:
    return [{"expressionType": "SQL", "clause": "WHERE", "sqlExpression": sql}]


def column(sql: str, label: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label}


def pie(groupby: list, value: dict, limit: int, filter_sql: str | None = None) -> dict:
    return {"groupby": groupby, "metric": value, "row_limit": limit, "sort_by_metric": True,
            "donut": True, "show_labels": True, "label_type": "key_percent", "show_legend": True,
            "color_scheme": "supersetColors", "adhoc_filters": where(filter_sql) if filter_sql else []}


def bar(x: str | dict, value: dict, fmt: str, filter_sql: str | None = None, by_value: bool = True) -> dict:
    """One bar per category of x, tallest first (or in label order when by_value is off)."""
    return {"x_axis": x, "metrics": [value], "groupby": [], "show_value": True, "y_axis_format": fmt,
            "x_axis_sort": value["label"] if by_value else (x if isinstance(x, str) else x["label"]),
            "x_axis_sort_asc": not by_value, "row_limit": 15, "color_scheme": "d3Category10", "xAxisLabelRotation": 45,
            "adhoc_filters": where(filter_sql) if filter_sql else []}


REVENUE = metric("SUM(revenue)", "Revenue (USD)")
ORDERS = metric("SUM(orders)", "Orders")
# reconciliation: only hours both layers fully cover (status ok/warn), see pipelines/batch/reconciliation.py
COVERED = "status IN ('ok', 'warn')"
BATCH = metric(f"SUM(CASE WHEN {COVERED} THEN batch_value END)", "Batch (Silver)")
STREAM = metric(f"SUM(CASE WHEN {COVERED} THEN stream_value END)", "Stream (ClickHouse)")
DIFF_PCT = metric(f"ROUND(100.0 * (SUM(CASE WHEN {COVERED} THEN batch_value END) - SUM(CASE WHEN {COVERED} "
                  f"THEN stream_value END)) / SUM(CASE WHEN {COVERED} THEN batch_value END), 2)", "Gap (%)")
# business charts show the REES46 history timeline (2019-10..2020-04) only: the replay day sits on
# "now" and belongs to the reconciliation section, not to daily revenue
HISTORY = "< DATE '2021-01-01'"
# chaos bots get user_id >= 2e9 (services/clickstream-producer/producer/chaos.py): the ground truth
BOT_ID = "user_id >= 2000000000"


# --- headline cards -----------------------------------------------------------------------------
# A Handlebars chart rather than "big number": it can show a unit and a live "/ total" next to the
# value. The numbers are formatted in SQL, so each metric returns text. Superset strips style and
# class attributes from the template, so sizing relies on plain HTML headings.
def kpi(note: str, filter_sql: str | None = None, **values: str) -> dict:
    """Card showing {{value}} with `note` under it; `note` may use the other keys: "/ {{total}} users"."""
    template = "{{#each data}}<h2>{{value}}</h2>" + note + "{{/each}}"
    return {"query_mode": "aggregate", "groupby": [], "metrics": [metric(sql, key) for key, sql in values.items()],
            "handlebarsTemplate": template, "row_limit": 1,
            "adhoc_filters": where(filter_sql) if filter_sql else []}


def integer(expr: str) -> str:
    """Trino: 1234567 -> '1,234,567'."""
    return f"format('%,d', CAST({expr} AS bigint))"


def decimal(expr: str, places: int) -> str:
    return f"format('%,.{places}f', CAST({expr} AS double))"


def percent(part: str, whole: str) -> str:
    return f"format('%.1f%%', 1e2 * {part} / {whole})"


def ch_integer(expr: str) -> str:
    """ClickHouse has no thousands separator: group the reversed digits in threes."""
    return (f"reverse(trim(TRAILING ',' FROM replaceRegexpAll(reverse(toString(toUInt64({expr}))), "
            "'([0-9]{3})', '\\\\1,')))")


def ch_percent(part: str, whole: str) -> str:
    return f"concat(toDecimalString(100 * {part} / {whole}, 1), '%')"


def friendly(col: str, label: str, names: dict[str, str]) -> dict:
    """Column shown under a readable header, with raw codes replaced by readable values."""
    cases = " ".join(f"WHEN '{raw}' THEN '{shown}'" for raw, shown in names.items())
    return column(f"CASE {col} {cases} ELSE {col} END", label)


CATEGORY = friendly("category_l1", "Category", {
    "electronics": "Electronics", "unknown": "Uncategorized", "computers": "Computers",
    "appliances": "Appliances", "furniture": "Furniture", "construction": "Construction", "auto": "Automotive",
    "kids": "Kids", "apparel": "Apparel", "sport": "Sports", "accessories": "Accessories",
    "medicine": "Medicine", "stationery": "Stationery", "country_yard": "Garden"})
PRICE_CHANGE = friendly("change_bucket", "Price change", {
    "discount >= 10%": "Price cut, 10% or more", "discount < 10%": "Price cut, under 10%",
    "increase < 10%": "Price rise, under 10%", "increase >= 10%": "Price rise, 10% or more"})
RECON_METRIC = friendly("metric", "Metric", {
    "revenue": "Revenue", "views": "Views", "carts": "Add-to-carts", "purchases": "Purchases",
    "purchases_enriched": "Purchases (with product)"})
DQ_CHECK = friendly("check_name", "Check", {
    "event_type_accepted": "Event type is valid", "event_id_not_null": "Event ID present",
    "user_id_positive": "User ID is valid", "user_session_not_null": "Session ID present",
    "event_time_in_range": "Event time in range", "event_time_not_null": "Event time present",
    "price_in_range": "Price in range", "product_id_positive": "Product ID is valid"})

# the count and share go into the step name so they are readable on the chart itself; `pad` adds
# blank lines that push the label of a thin step below its shape
_FUNNEL_STEP = ("SELECT {pad}'{label}' || chr(10) || format('%,d (%.1f%%)', SUM({expr}), "
                "1e2 * SUM({expr}) / SUM(sessions)) AS step, "
                "SUM({expr}) AS sessions FROM delta.gold.mart_funnel_daily "
                "WHERE date_day < DATE '2021-01-01'")
_BOTS = "(SELECT user_id FROM realtime.rt_bot_alerts)"
_CART_AND_SESSIONS = ("(SELECT user_session, user_id FROM realtime.rt_sessions "
                      "UNION ALL SELECT user_session, user_id FROM realtime.rt_cart_abandon)")
# name -> (backend, SQL). Used as "virtual:<name>" in CHARTS.
VIRTUAL: dict[str, tuple[str, str]] = {
    # each step is a subset of the one above; purchases made without a cart event are not in step 3
    "v_session_funnel": ("trino", " UNION ALL ".join(
        _FUNNEL_STEP.format(label=label, expr=expr, pad=pad) for label, expr, pad in [
            ("All sessions", "sessions", ""),
            ("Added to cart", "sessions_with_cart", "chr(10) || chr(10) || chr(10) || "),
            ("Bought from cart", "sessions_with_cart - abandoned_sessions", "chr(10) || chr(10) || chr(10) || ")])),
    # one row of totals, so a card can show "part / whole"
    "v_cart_totals": ("clickhousedb",
        "SELECT (SELECT uniqExact(user_session) FROM realtime.rt_cart_abandon) AS abandoned_sessions, "
        f"(SELECT uniqExact(user_session) FROM {_CART_AND_SESSIONS}) AS all_sessions, "
        "(SELECT uniqExact(user_id) FROM realtime.rt_cart_abandon) AS abandoned_users, "
        f"(SELECT uniqExact(user_id) FROM {_CART_AND_SESSIONS}) AS all_users, "
        "(SELECT sum(cart_value) FROM realtime.rt_cart_abandon) AS abandoned_value"),
    "v_bot_totals": ("clickhousedb",
        f"SELECT uniqExact(user_id) AS flagged, uniqExactIf(user_id, {BOT_ID}) AS simulated, "
        f"(SELECT uniqExact(user_id) FROM realtime.rt_purchases WHERE user_id IN {_BOTS}) AS buyers, "
        f"(SELECT uniqExact(event_id) FROM realtime.rt_purchases WHERE user_id IN {_BOTS}) AS purchases "
        "FROM realtime.rt_bot_alerts"),
    "v_bot_users": ("clickhousedb",
        "SELECT a.user_id AS user_id, a.first_flag AS first_flag, a.last_flag AS last_flag, "
        "p.orders AS purchases, p.value AS purchase_value, p.first_buy AS first_buy, p.last_buy AS last_buy "
        "FROM (SELECT user_id, min(window_start) AS first_flag, max(window_start) AS last_flag "
        "FROM realtime.rt_bot_alerts GROUP BY user_id) AS a "
        "LEFT JOIN (SELECT user_id, count() AS orders, sum(price) AS value, min(event_time) AS first_buy, "
        "max(event_time) AS last_buy FROM (SELECT DISTINCT event_id, user_id, price, event_time "
        f"FROM realtime.rt_purchases WHERE user_id IN {_BOTS}) GROUP BY user_id) AS p ON a.user_id = p.user_id"),
    "v_time_range": ("clickhousedb",
        "SELECT '1. Abandoned carts (alert time)' AS source, min(alerted_at) AS from_time, max(alerted_at) AS to_time, "
        "uniqExact(user_id) AS users FROM realtime.rt_cart_abandon "
        "UNION ALL SELECT '2. Users flagged as bots', toDateTime64(min(window_start), 3), "
        "toDateTime64(max(window_start), 3), uniqExact(user_id) FROM realtime.rt_bot_alerts "
        "UNION ALL SELECT '3. Purchases by flagged users', min(event_time), max(event_time), "
        f"uniqExact(user_id) FROM realtime.rt_purchases WHERE user_id IN {_BOTS}"),
}

CARD = 22  # height of a headline card, in Superset grid units

# (name, dataset "schema.table", viz_type, params, width 1-12, height)
CHARTS: list[tuple[str, str, str, dict, int, int]] = [
    # --- revenue --------------------------------------------------------------------------------
    ("Revenue", "gold.mart_daily_sales", "handlebars",
     kpi("USD", f"date_day {HISTORY}", value=decimal("SUM(revenue)", 0)), 4, CARD),
    # order counts come from fact_orders: mart_daily_sales is per category x brand, so an order
    # with items in two categories would be counted twice there
    ("Orders", "gold.fact_orders", "handlebars",
     kpi("orders", f"order_date {HISTORY}", value=integer("COUNT(*)")), 4, CARD),
    ("Average order value (AOV)", "gold.fact_orders", "handlebars",
     kpi("USD / order", f"order_date {HISTORY}", value=decimal("SUM(revenue) / COUNT(*)", 2)), 4, CARD),
    ("Daily revenue", "gold.mart_daily_sales", "echarts_timeseries_bar",
     {"x_axis": "date_day", "time_grain_sqla": "P1D", "metrics": [REVENUE], "groupby": [],
      "x_axis_time_format": "%d %b %Y", "y_axis_format": ",.0f", "show_value": True,
      "row_limit": 1000, "adhoc_filters": where(f"date_day {HISTORY}")}, 6, 50),
    # horizontal bars are drawn bottom-up: ascending puts the largest category on top
    ("Revenue by category (top 10)", "gold.mart_daily_sales", "echarts_timeseries_bar",
     {"x_axis": CATEGORY, "metrics": [REVENUE], "groupby": [], "x_axis_sort": "Revenue (USD)",
      "x_axis_sort_asc": True, "row_limit": 10, "y_axis_format": ",.0f",
      "orientation": "horizontal", "adhoc_filters": where(f"date_day {HISTORY}")}, 6, 50),
    ("Revenue share by brand", "gold.mart_daily_sales", "pie",
     pie([column("brand", "Brand")], REVENUE, 8, f"date_day {HISTORY} AND brand <> 'unknown'"), 5, 50),
    ("Top 10 brands by revenue", "gold.mart_daily_sales", "table",
     {"query_mode": "aggregate", "groupby": [column("brand", "Brand")], "metrics": [REVENUE, ORDERS,
      metric("SUM(revenue) / SUM(orders)", "AOV (USD)")], "timeseries_limit_metric": REVENUE,
      "order_desc": True, "row_limit": 10, "adhoc_filters": where(f"date_day {HISTORY}")}, 7, 50),

    # --- customer behavior ----------------------------------------------------------------------
    ("Total sessions", "gold.mart_funnel_daily", "handlebars",
     kpi("sessions", f"date_day {HISTORY}", value=integer("SUM(sessions)")), 4, CARD),
    ("Sessions with a purchase", "gold.mart_funnel_daily", "handlebars",
     kpi("({{part}} / {{total}} sessions)", f"date_day {HISTORY}",
         value=percent("SUM(converted_sessions)", "SUM(sessions)"),
         part=integer("SUM(converted_sessions)"), total=integer("SUM(sessions)")), 4, CARD),
    ("Cart abandonment rate", "gold.mart_funnel_daily", "handlebars",
     kpi("({{part}} / {{total}} sessions with a cart)", f"date_day {HISTORY}",
         value=percent("SUM(abandoned_sessions)", "SUM(sessions_with_cart)"),
         part=integer("SUM(abandoned_sessions)"), total=integer("SUM(sessions_with_cart)")), 4, CARD),
    # label_type 0 = category name only: the name already carries the numbers
    ("Session conversion funnel", "virtual:v_session_funnel", "funnel",
     {"groupby": [column("step", "Step")], "metric": metric("SUM(sessions)", "Sessions"), "row_limit": 3,
      "sort_by_metric": True, "orient": "horizontal", "sort": "descending", "gap": 4, "show_labels": True,
      "label_type": 0, "show_legend": False, "number_format": ",d", "color_scheme": "supersetColors"}, 6, 40),
    ("Session share by category", "gold.mart_funnel_daily", "pie",
     pie([CATEGORY], metric("SUM(sessions)", "Sessions"), 7, f"date_day {HISTORY}"), 6, 40),
    ("Purchase rate by category (%)", "gold.mart_funnel_daily", "echarts_timeseries_bar",
     bar(CATEGORY, metric("ROUND(100.0 * SUM(converted_sessions) / SUM(sessions), 2)", "With purchase (%)"),
         ".1f", f"date_day {HISTORY}"), 12, 40),
    ("Conversion by category", "gold.mart_funnel_daily", "table",
     {"query_mode": "aggregate", "groupby": [CATEGORY],
      "metrics": [metric("SUM(sessions)", "Sessions"),
                  metric("ROUND(100.0 * SUM(converted_sessions) / SUM(sessions), 2)", "With purchase (%)"),
                  metric("ROUND(100.0 * SUM(abandoned_sessions) / NULLIF(SUM(sessions_with_cart), 0), 2)",
                         "Cart abandoned (%)")],
      "timeseries_limit_metric": metric("SUM(sessions)", "Sessions"), "order_desc": True, "row_limit": 15,
      "adhoc_filters": where(f"date_day {HISTORY}")}, 6, 50),
    ("Price changes vs. conversion (SCD2)", "gold.mart_price_changes", "table",
     {"query_mode": "aggregate", "groupby": [PRICE_CHANGE],
      "metrics": [metric("COUNT(*)", "Price changes"),
                  metric("ROUND(100 * AVG(conv_before), 3)", "Conv. before (%)"),
                  metric("ROUND(100 * AVG(conv_after), 3)", "Conv. after (%)")],
      "timeseries_limit_metric": metric("COUNT(*)", "Price changes"), "order_desc": True,
      "row_limit": 20, "adhoc_filters": where(f"CAST(changed_at AS DATE) {HISTORY}")}, 6, 50),

    # --- cart abandonment and bots (speed layer, ClickHouse) ------------------------------------
    ("Abandoned sessions (Q3)", "virtual:v_cart_totals", "handlebars",
     kpi("/ {{total}} sessions", value=ch_integer("any(abandoned_sessions)"),
         total=ch_integer("any(all_sessions)")), 4, CARD),
    ("Users who abandoned", "virtual:v_cart_totals", "handlebars",
     kpi("/ {{total}} users", value=ch_integer("any(abandoned_users)"), total=ch_integer("any(all_users)")), 4, CARD),
    ("Abandon rate", "virtual:v_cart_totals", "handlebars",
     kpi("of all users", value=ch_percent("any(abandoned_users)", "any(all_users)")), 4, CARD),
    ("Total active users", "virtual:v_cart_totals", "handlebars",
     kpi("users", value=ch_integer("any(all_users)")), 4, CARD),
    ("Abandoned cart value", "virtual:v_cart_totals", "handlebars",
     kpi("USD", value=ch_integer("round(any(abandoned_value))")), 4, CARD),
    ("Bots flagged (Q4)", "virtual:v_bot_totals", "handlebars",
     kpi("users", value=ch_integer("any(flagged)")), 4, CARD),
    ("Bot precision", "virtual:v_bot_totals", "handlebars",
     kpi("({{part}} / {{total}} users)", value=ch_percent("any(simulated)", "any(flagged)"),
         part=ch_integer("any(simulated)"), total=ch_integer("any(flagged)")), 4, CARD),
    ("Bots that bought", "virtual:v_bot_totals", "handlebars",
     kpi("/ {{total}} flagged", value=ch_integer("any(buyers)"), total=ch_integer("any(flagged)")), 4, CARD),
    ("Bot purchases", "virtual:v_bot_totals", "handlebars",
     kpi("purchases", value=ch_integer("any(purchases)")), 4, CARD),
    ("Data time range", "virtual:v_time_range", "table",
     {"query_mode": "aggregate",
      "groupby": [column("source", "Data"), column("from_time", "From"), column("to_time", "To")],
      "metrics": [metric("sum(users)", "Users")], "row_limit": 10}, 12, 25),
    ("Purchases made by flagged users", "virtual:v_bot_users", "table",
     {"query_mode": "aggregate",
      "groupby": [column("user_id", "User ID"),
                  column(f"if({BOT_ID}, 'Simulated bot', 'Real user (false positive)')", "Type"),
                  column("first_buy", "First purchase"), column("last_buy", "Last purchase")],
      "metrics": [metric("sum(purchases)", "Purchases"), metric("round(sum(purchase_value), 2)", "Value (USD)")],
      "adhoc_filters": where("purchases > 0"), "row_limit": 20}, 12, 25),
    ("Abandoned carts by value", "ch:realtime.rt_cart_abandon", "echarts_timeseries_bar",
     bar(column("multiIf(cart_value < 100, '1. Under 100', cart_value < 300, '2. 100-300', "
                "cart_value < 1000, '3. 300-1,000', '4. Over 1,000')", "Cart value (USD)"),
         metric("uniqExact(user_session)", "Sessions"), ",d", by_value=False), 7, 50),
    ("Items per abandoned cart", "ch:realtime.rt_cart_abandon", "pie",
     pie([column("if(cart_items >= 3, '3 or more', toString(cart_items))", "Items")],
         metric("uniqExact(user_session)", "Sessions"), 5), 5, 50),
    ("Top 10 suspected bots", "ch:realtime.rt_bot_alerts", "table",
     {"query_mode": "aggregate", "groupby": [column("user_id", "User ID")],
      "metrics": [metric("MAX(event_count)", "Peak events / 10s"),
                  metric("ROUND(MAX(zscore), 1)", "Peak z-score"), metric("COUNT(*)", "Alerts")],
      "timeseries_limit_metric": metric("MAX(event_count)", "Peak events / 10s"),
      "order_desc": True, "row_limit": 10}, 7, 50),
    ("Bot alerts: correct vs. false positive", "ch:realtime.rt_bot_alerts", "pie",
     pie([column(f"if({BOT_ID}, 'Simulated bot (correct)', 'Real user (false positive)')", "Type")],
         metric("uniqExact(user_id)", "Users"), 2), 5, 50),

    # --- data quality and batch-vs-stream reconciliation ----------------------------------------
    ("Quality checks run", "silver.dq_results", "handlebars",
     kpi("checks", value=integer("COUNT(*)")), 4, CARD),
    ("Failed rows", "silver.dq_results", "handlebars",
     kpi("/ {{total}} row checks", value=integer("SUM(failed_rows)"), total=integer("SUM(total_rows)")), 4, CARD),
    # late_events is per hour and repeated on every metric row: count it once
    ("Late events caught by batch", "gold.mart_reconciliation", "handlebars",
     kpi("events", f"{COVERED} AND metric = 'views'", value=integer("SUM(late_events)")), 4, CARD),
    ("Batch vs. stream reconciliation", "gold.mart_reconciliation", "table",
     {"query_mode": "aggregate", "groupby": [column("check_date", "Date"), RECON_METRIC],
      "metrics": [BATCH, STREAM,
                  DIFF_PCT,
                  metric(f"COUNT_IF({COVERED})", "Hours compared"),
                  metric(f"COUNT_IF(NOT {COVERED})", "Hours excluded"),
                  metric(f"SUM(CASE WHEN {COVERED} THEN late_events END)", "Late events (batch)")],
      "order_desc": True, "row_limit": 50}, 7, 50),
    ("Batch vs. stream gap by metric (%)", "gold.mart_reconciliation", "echarts_timeseries_bar",
     {"x_axis": RECON_METRIC, "metrics": [DIFF_PCT], "groupby": [], "x_axis_sort": "Gap (%)",
      "x_axis_sort_asc": False, "show_value": True, "y_axis_format": ".2f", "row_limit": 10}, 5, 50),
    ("Data quality checks (DQ gate)", "silver.dq_results", "table",
     {"query_mode": "aggregate", "groupby": [column("run_date", "Run date"), DQ_CHECK],
      "metrics": [metric("SUM(failed_rows)", "Failed rows"), metric("SUM(total_rows)", "Rows checked")],
      "timeseries_limit_metric": metric("SUM(failed_rows)", "Failed rows"), "order_desc": True,
      "row_limit": 100}, 12, 50),
]

# dashboard title -> chart names in layout order; rows fill up to a width of 12
PAGES: dict[str, list[str]] = {
    "E-commerce Revenue": [
        "Revenue", "Orders", "Average order value (AOV)",
        "Daily revenue", "Revenue by category (top 10)",
        "Revenue share by brand", "Top 10 brands by revenue",
    ],
    "Customer Behavior": [
        "Total sessions", "Sessions with a purchase", "Cart abandonment rate",
        "Session conversion funnel", "Session share by category",
        "Purchase rate by category (%)",
        "Conversion by category", "Price changes vs. conversion (SCD2)",
    ],
    "Cart Abandonment & Bots": [
        "Abandoned sessions (Q3)", "Abandoned cart value", "Users who abandoned",
        "Total active users", "Abandon rate", "Bots flagged (Q4)",
        "Bot precision", "Bots that bought", "Bot purchases",
        "Data time range",
        "Purchases made by flagged users",
        "Abandoned carts by value", "Items per abandoned cart",
        "Top 10 suspected bots", "Bot alerts: correct vs. false positive",
    ],
    "Data Quality & Reconciliation": [
        "Quality checks run", "Failed rows", "Late events caught by batch",
        "Batch vs. stream reconciliation", "Batch vs. stream gap by metric (%)",
        "Data quality checks (DQ gate)",
    ],
}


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
    if backend == "virtual":
        engine, sql = VIRTUAL[name]
        for d in [d for d in existing if d["table_name"] == name]:
            if d.get("sql_synced"):
                return d["id"]
            c.call("DELETE", f"/api/v1/dataset/{d['id']}")
            existing.remove(d)
        ds_id = c.call("POST", "/api/v1/dataset/", {"database": db_ids[engine], "table_name": name,
                                                    "schema": "default" if engine == "trino" else "realtime",
                                                    "sql": sql})["id"]
        existing.append({"id": ds_id, "table_name": name, "sql_synced": True})
        return ds_id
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
    sys.stdout.reconfigure(encoding="utf-8")  # Windows consoles default to cp1252
    p = argparse.ArgumentParser()
    p.add_argument("--url", default=f"http://localhost:{os.getenv('SUPERSET_PORT', '8088')}")
    p.add_argument("--user", default=os.getenv("SUPERSET_ADMIN_USER", "admin"))
    p.add_argument("--password", default=os.getenv("SUPERSET_ADMIN_PASSWORD", "admin123"))
    a = p.parse_args()
    c = Client(a.url, a.user, a.password)

    db_ids = {d["backend"]: d["id"] for d in c.list_all("database")}
    names = {name for name, *_ in CHARTS}
    for d in c.list_all("dashboard"):
        if d["dashboard_title"] in {OLD_DASHBOARD, *PAGES}:
            c.call("DELETE", f"/api/v1/dashboard/{d['id']}")
    for ch in c.list_all("chart"):
        if ch["slice_name"] in names:
            c.call("DELETE", f"/api/v1/chart/{ch['id']}")

    datasets = c.list_all("dataset")
    created: dict[str, tuple[int, int, int]] = {}
    for name, fqn, viz, params, width, height in CHARTS:
        ds_id = ensure_dataset(c, db_ids, fqn, datasets)
        form = {"viz_type": viz, "datasource": f"{ds_id}__table", **NO_FILTER, **params}
        chart_id = c.call("POST", "/api/v1/chart/", {
            "slice_name": name, "viz_type": viz, "datasource_id": ds_id, "datasource_type": "table",
            "params": json.dumps(form)})["id"]
        created[name] = (chart_id, width, height)
        print(f"chart {chart_id:>4}  {name}")

    for title, entries in PAGES.items():
        charts = [created[n] for n in entries]
        dash_id = c.call("POST", "/api/v1/dashboard/", {
            "dashboard_title": title, "published": True,
            "position_json": json.dumps(layout(charts))})["id"]
        for chart_id, *_ in charts:
            c.call("PUT", f"/api/v1/chart/{chart_id}", {"dashboards": [dash_id]})
        print(f"{title}: {a.url}/superset/dashboard/{dash_id}/")


if __name__ == "__main__":
    main()

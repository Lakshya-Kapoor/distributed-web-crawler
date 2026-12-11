"""Generates crawler-dashboards.ndjson (Kibana saved objects) from code.

    python3 observability/kibana/build_dashboards.py

The output is committed and imported by Ansible (role kibana_dashboards). Visualizations use the
aggregation-based editor so every panel stays editable in Kibana.
"""

import json
from pathlib import Path

DATA_VIEW = "crawler-logs"
OUT = Path(__file__).with_name("crawler-dashboards.ndjson")
objects: list[dict] = []

FAILURE_EVENTS = ["job_retry_scheduled", "job_failed_dlq", "lease_reaped", "lease_lost", "claim_conflict",
                  "throttle_deferred", "robots_disallowed"]
WORKER_EVENTS = ["worker_started", "worker_draining", "worker_stopped", "partitions_assigned", "rebalance_draining"]


def kql_any(field: str, values: list[str]) -> str:
    return f"{field}:(" + " or ".join(values) + ")"


def search_source(query: str = "") -> dict:
    return {
        "searchSourceJSON": json.dumps({
            "query": {"query": query, "language": "kuery"},
            "filter": [],
            "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index",
        })
    }


INDEX_REF = [{"name": "kibanaSavedObjectMeta.searchSourceJSON.index", "type": "index-pattern", "id": DATA_VIEW}]


def axis_params(kind: str, title: str, mode: str = "normal") -> dict:
    return {
        "type": kind,
        "grid": {"categoryLines": False, "valueAxis": "ValueAxis-1"},
        "categoryAxes": [{"id": "CategoryAxis-1", "type": "category", "position": "bottom", "show": True,
                          "style": {}, "scale": {"type": "linear"},
                          "labels": {"show": True, "filter": True, "truncate": 100}, "title": {}}],
        "valueAxes": [{"id": "ValueAxis-1", "name": "LeftAxis-1", "type": "value", "position": "left", "show": True,
                       "style": {}, "scale": {"type": "linear", "mode": mode},
                       "labels": {"show": True, "rotate": 0, "filter": False, "truncate": 100},
                       "title": {"text": title}}],
        "seriesParams": [{"show": True, "type": kind, "mode": mode, "data": {"label": title, "id": "1"},
                          "valueAxis": "ValueAxis-1", "drawLinesBetweenPoints": True, "lineWidth": 2,
                          "interpolate": "linear", "showCircles": True}],
        "addTooltip": True, "addLegend": True, "legendPosition": "right", "times": [], "addTimeMarker": False,
        "thresholdLine": {"show": False, "value": 10, "width": 1, "style": "full", "color": "#E7664C"},
        "labels": {}, "detailedTooltip": True, "palette": {"type": "palette", "name": "default"},
    }


def date_hist(agg_id: str = "2") -> dict:
    return {"id": agg_id, "enabled": True, "type": "date_histogram", "schema": "segment",
            "params": {"field": "@timestamp", "useNormalizedEsInterval": True, "interval": "auto",
                       "drop_partials": False, "min_doc_count": 1, "extended_bounds": {}}}


def terms(agg_id: str, field: str, schema: str, size: int = 10, order_by: str = "1") -> dict:
    return {"id": agg_id, "enabled": True, "type": "terms", "schema": schema,
            "params": {"field": field, "orderBy": order_by, "order": "desc", "size": size,
                       "otherBucket": False, "missingBucket": False}}


def count(label: str = "Count") -> dict:
    return {"id": "1", "enabled": True, "type": "count", "schema": "metric", "params": {"customLabel": label}}


def vis(vid: str, title: str, vis_type: str, aggs: list, params: dict, query: str = "", description: str = "") -> str:
    objects.append({
        "id": vid, "type": "visualization",
        "attributes": {
            "title": title, "description": description, "uiStateJSON": "{}", "version": 1,
            "visState": json.dumps({"title": title, "type": vis_type, "aggs": aggs, "params": params}),
            "kibanaSavedObjectMeta": search_source(query),
        },
        "references": INDEX_REF,
    })
    return vid


def metric_vis(vid: str, title: str, query: str, label: str, agg: dict | None = None) -> str:
    params = {"addTooltip": True, "addLegend": False, "type": "metric",
              "metric": {"percentageMode": False, "useRanges": False, "colorSchema": "Green to Red",
                         "metricColorMode": "None", "colorsRange": [{"from": 0, "to": 10000}],
                         "labels": {"show": True}, "invertColors": False,
                         "style": {"bgFill": "#000", "bgColor": False, "labelColor": False, "subText": "",
                                   "fontSize": 36}}}
    return vis(vid, title, "metric", [agg or count(label)], params, query)


def table_vis(vid: str, title: str, aggs: list, query: str, per_page: int = 10) -> str:
    params = {"perPage": per_page, "showPartialRows": False, "showMetricsAtAllLevels": False,
              "showTotal": False, "totalFunc": "sum", "percentageCol": "", "autoFitRowToContent": False}
    return vis(vid, title, "table", aggs, params, query)


def search(sid: str, title: str, query: str, columns: list[str]) -> str:
    objects.append({
        "id": sid, "type": "search",
        "attributes": {"title": title, "description": "", "columns": columns,
                       "sort": [["@timestamp", "desc"]], "kibanaSavedObjectMeta": search_source(query)},
        "references": INDEX_REF,
    })
    return sid


def dashboard(did: str, title: str, description: str, panels: list[tuple[str, str, int, int, int, int]]) -> None:
    """panels: (type, id, x, y, w, h) on Kibana's 48-column grid."""
    panels_json, refs = [], []
    for i, (ptype, pid, x, y, w, h) in enumerate(panels, start=1):
        panels_json.append({"version": "8.19.26", "type": ptype, "panelIndex": str(i),
                            "gridData": {"x": x, "y": y, "w": w, "h": h, "i": str(i)},
                            "embeddableConfig": {"enhancements": {}}, "panelRefName": f"panel_{i}"})
        refs.append({"name": f"panel_{i}", "type": ptype, "id": pid})
    objects.append({
        "id": did, "type": "dashboard",
        "attributes": {
            "title": title, "description": description, "version": 1, "timeRestore": True,
            "timeFrom": "now-1h", "timeTo": "now", "refreshInterval": {"pause": False, "value": 10000},
            "panelsJSON": json.dumps(panels_json),
            "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "syncCursor": True,
                                       "syncTooltips": False, "hidePanelTitles": False}),
            "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"},
                                                                       "filter": []})},
        },
        "references": refs,
    })


# --------------------------------------------------------------------------- data view
objects.append({
    "id": DATA_VIEW, "type": "index-pattern",
    "attributes": {"title": "crawler-logs-*", "timeFieldName": "@timestamp", "name": "Crawler logs"},
    "references": [],
})

# --------------------------------------------------------------------------- headline metrics
m_completed = metric_vis("crawler-m-completed", "Jobs completed", "app.event:job_completed", "Completed")
m_dlq = metric_vis("crawler-m-dlq", "Dead-lettered jobs", "app.event:job_failed_dlq", "Failed (DLQ)")
m_retries = metric_vis("crawler-m-retries", "Retries scheduled", "app.event:job_retry_scheduled", "Retries")
m_conflicts = metric_vis("crawler-m-conflicts", "Duplicate deliveries ignored", "app.event:claim_conflict",
                         "Claim conflicts")
m_reaped = metric_vis("crawler-m-reaped", "Leases recovered", "app.event:lease_reaped", "Leases reaped")
m_pods = metric_vis("crawler-m-pods", "Worker pods seen", "app.service:crawler-worker", "Worker pods",
                    {"id": "1", "enabled": True, "type": "cardinality", "schema": "metric",
                     "params": {"field": "app.pod", "customLabel": "Worker pods"}})
m_dups = metric_vis("crawler-m-duplicates", "Duplicate URLs rejected", "app.event:jobs_registered", "Duplicates",
                    {"id": "1", "enabled": True, "type": "sum", "schema": "metric",
                     "params": {"field": "app.duplicates", "customLabel": "Duplicate URLs rejected"}})
m_errors = metric_vis("crawler-m-errors", "Error log lines", "app.level:ERROR", "Errors")

# --------------------------------------------------------------------------- time series
v_by_pod = vis("crawler-v-completed-by-pod", "Jobs completed per worker pod", "histogram",
               [count("Jobs completed"), date_hist(), terms("3", "app.pod", "group", 10)],
               axis_params("histogram", "Jobs completed", "stacked"), "app.event:job_completed")
v_outcomes = vis("crawler-v-outcomes", "Job outcomes over time", "line",
                 [count("Events"), date_hist(),
                  terms("3", "app.event", "group", 10)],
                 axis_params("line", "Events"),
                 kql_any("app.event", ["job_completed", "job_retry_scheduled", "job_failed_dlq", "robots_disallowed"]))
v_active_pods = vis("crawler-v-active-pods", "Active worker pods (scaling)", "line",
                    [{"id": "1", "enabled": True, "type": "cardinality", "schema": "metric",
                      "params": {"field": "app.pod", "customLabel": "Worker pods"}}, date_hist()],
                    axis_params("line", "Worker pods"), "app.service:crawler-worker")
v_latency = vis("crawler-v-latency", "Fetch latency (p50 / p95, ms)", "line",
                [{"id": "1", "enabled": True, "type": "percentiles", "schema": "metric",
                  "params": {"field": "app.duration_ms", "percents": [50, 95], "customLabel": "Fetch ms"}},
                 date_hist()],
                axis_params("line", "Milliseconds"), "app.event:job_completed")
v_failures = vis("crawler-v-failures", "Failure & recovery events over time", "histogram",
                 [count("Events"), date_hist(), terms("3", "app.event", "group", 10)],
                 axis_params("histogram", "Events", "stacked"), kql_any("app.event", FAILURE_EVENTS))
v_errors_by_service = vis("crawler-v-errors-by-service", "Errors by service", "histogram",
                          [count("Error lines"), date_hist(), terms("3", "app.service", "group", 10)],
                          axis_params("histogram", "Error lines", "stacked"), "app.level:ERROR")

# --------------------------------------------------------------------------- breakdowns
pie_params = {"type": "pie", "addTooltip": True, "legendDisplay": "show", "legendPosition": "right",
              "isDonut": True, "nestedLegend": False, "distinctColors": True, "truncateLegend": True,
              "maxLegendLines": 1, "labels": {"show": False, "values": True, "last_level": True, "truncate": 100},
              "palette": {"type": "palette", "name": "default"}}
v_status = vis("crawler-v-http-status", "HTTP status codes", "pie",
               [count("Pages"), terms("2", "app.http_status", "segment", 10)], pie_params, "app.event:job_completed")
v_domains = table_vis("crawler-v-domains", "Top crawled domains",
                      [count("Pages"), terms("2", "app.domain", "bucket", 15)], "app.event:job_completed")
v_worker_table = table_vis("crawler-v-worker-table", "Work done per pod",
                           [count("Jobs completed"), terms("2", "app.pod", "bucket", 20)], "app.event:job_completed", 20)
v_lifecycle = table_vis("crawler-v-worker-lifecycle", "Worker lifecycle events (scale up/down, rebalances)",
                        [count("Events"), terms("2", "app.pod", "bucket", 30, "_key"),
                         terms("3", "app.event", "bucket", 10)],
                        kql_any("app.event", WORKER_EVENTS), 15)
v_error_messages = table_vis("crawler-v-error-messages", "Most frequent errors",
                             [count("Occurrences"), terms("2", "app.error.keyword", "bucket", 20),
                              terms("3", "app.event", "bucket", 5)],
                             "app.level:(ERROR or WARNING) and app.error:*", 20)

# --------------------------------------------------------------------------- saved searches
s_dlq = search("crawler-s-dlq", "Dead-lettered jobs", "app.event:job_failed_dlq",
               ["app.job_id", "app.url", "app.attempt", "app.error", "app.source"])
s_errors = search("crawler-s-errors", "Application errors", "app.level:ERROR",
                  ["app.service", "app.pod", "app.event", "app.error", "message"])
s_jobs = search("crawler-s-job-trace", "Job lifecycle trace (filter by app.job_id)",
                "app.job_id:*", ["app.event", "app.job_id", "app.worker_id", "app.attempt", "app.http_status", "app.error"])

# --------------------------------------------------------------------------- dashboards
dashboard("crawler-d-activity", "Crawler - Crawling activity",
          "What is being crawled, by whom, and how much was deduplicated.", [
              ("visualization", m_completed, 0, 0, 12, 7), ("visualization", m_dups, 12, 0, 12, 7),
              ("visualization", m_pods, 24, 0, 12, 7), ("visualization", m_dlq, 36, 0, 12, 7),
              ("visualization", v_by_pod, 0, 7, 32, 15), ("visualization", v_status, 32, 7, 16, 15),
              ("visualization", v_domains, 0, 22, 24, 15), ("visualization", v_worker_table, 24, 22, 24, 15),
          ])
dashboard("crawler-d-workers", "Crawler - Workers & autoscaling",
          "KEDA scaling as seen from the workers: pods over time, lifecycle and rebalances.", [
              ("visualization", v_active_pods, 0, 0, 24, 15), ("visualization", v_by_pod, 24, 0, 24, 15),
              ("visualization", m_conflicts, 0, 15, 12, 7), ("visualization", m_reaped, 12, 15, 12, 7),
              ("visualization", v_lifecycle, 24, 15, 24, 22), ("visualization", v_worker_table, 0, 22, 24, 15),
          ])
dashboard("crawler-d-failures", "Crawler - Failures & recovery",
          "Retries, dead letters, lease recovery after worker crashes, and duplicate deliveries.", [
              ("visualization", m_retries, 0, 0, 12, 7), ("visualization", m_dlq, 12, 0, 12, 7),
              ("visualization", m_reaped, 24, 0, 12, 7), ("visualization", m_conflicts, 36, 0, 12, 7),
              ("visualization", v_failures, 0, 7, 48, 15),
              ("visualization", v_error_messages, 0, 22, 24, 16), ("search", s_dlq, 24, 22, 24, 16),
          ])
dashboard("crawler-d-throughput", "Crawler - Throughput & latency",
          "Processing throughput and fetch latency.", [
              ("visualization", m_completed, 0, 0, 16, 7), ("visualization", m_pods, 16, 0, 16, 7),
              ("visualization", m_retries, 32, 0, 16, 7),
              ("visualization", v_outcomes, 0, 7, 48, 14), ("visualization", v_latency, 0, 21, 48, 14),
          ])
dashboard("crawler-d-errors", "Crawler - Application errors",
          "ERROR-level log lines from every service.", [
              ("visualization", m_errors, 0, 0, 12, 7), ("visualization", v_errors_by_service, 12, 0, 36, 14),
              ("visualization", v_error_messages, 0, 14, 24, 16), ("search", s_errors, 24, 14, 24, 16),
              ("search", s_jobs, 0, 30, 48, 14),
          ])

OUT.write_text("".join(json.dumps(o, separators=(",", ":")) + "\n" for o in objects))
print(f"wrote {len(objects)} saved objects to {OUT}")

"""
api/rest.py
aiohttp REST API server – JSON endpoints + optional HTML dashboard.

Endpoints:
  GET /health       – JSON health status (200 OK / 503 ERROR)
  GET /metrics      – JSON detailed metrics
  GET /prometheus   – Prometheus plain-text metrics
  GET /nodes        – JSON per-node status
  GET /*.html       – HTML dashboard pages (when html_enabled = true)
"""

from __future__ import annotations

import html
import logging
from datetime import datetime
from typing import Any, Dict, List, Optional, TYPE_CHECKING

from aiohttp import web


def _h(value: Any) -> str:
    """HTML-escape a value before inserting into a template.

    Industrial PLC tag names, browse names from auto-browsed Object nodes,
    and string values from sensors can legally contain '<', '>', '&', '"', "'".
    Without escaping, a malicious or merely misconfigured tag can inject
    JavaScript into the operator dashboard (XSS).
    """
    if value is None:
        return "-"
    return html.escape(str(value), quote=True)

from config.models import RESTConfig, HealthConfig, NodeConfig
from core.enums import AggregationType, DeadbandType
from core.metrics import Metrics
from core.utils import VERSION, BUILD_DATE, CHANGELOG

if TYPE_CHECKING:
    from writers.csv_writer import CSVWriter
    from writers.database import DatabaseWriter
    from writers.influxdb import InfluxDBWriter
    from writers.mqtt_publisher import MQTTPublisherWriter


class RESTServer:
    """REST API for health and metrics."""

    def __init__(
        self,
        config: RESTConfig,
        health_config: HealthConfig,
        metrics: Metrics,
        csv_writer: Optional["CSVWriter"],
        db_writer: Optional["DatabaseWriter"],
        influx_writer: Optional["InfluxDBWriter"],
        mqtt_pub_writer: Optional["MQTTPublisherWriter"],
        nodes: List[NodeConfig],
        logger: logging.Logger,
    ):
        self.config = config
        self.health_config = health_config
        self.metrics = metrics
        self.csv_writer = csv_writer
        self.db_writer = db_writer
        self.influx_writer = influx_writer
        self.mqtt_pub_writer = mqtt_pub_writer
        self.logger = logger

        self._node_modes = {n.node_id: n.mode.value for n in nodes}
        self._node_deadbands = {
            n.node_id: {"type": n.deadband.type.value, "value": n.deadband.value}
            for n in nodes if n.deadband.type != DeadbandType.NONE
        }
        self._node_aggregations = {
            n.node_id: {
                "type": n.aggregation.type.value,
                "interval": n.aggregation.interval.value,
                "interval_seconds": n.aggregation.interval_seconds,
            }
            for n in nodes if n.aggregation.type != AggregationType.NONE
        }

        self.app = web.Application()
        self._setup_routes()
        self.runner: Optional[web.AppRunner] = None

    def _setup_routes(self) -> None:
        self.app.router.add_get("/health", self._health)
        self.app.router.add_get("/metrics", self._metrics)
        self.app.router.add_get("/prometheus", self._prometheus)
        self.app.router.add_get("/nodes", self._nodes)
        self.app.router.add_get("/version", self._version)
        if self.config.html_enabled:
            self.app.router.add_get("/", self._html_values)
            self.app.router.add_get("/values.html", self._html_values)
            self.app.router.add_get("/health.html", self._html_health)
            self.app.router.add_get("/metrics.html", self._html_metrics)
            self.app.router.add_get("/prometheus.html", self._html_prometheus)
            self.app.router.add_get("/nodes.html", self._html_nodes)
            self.app.router.add_get("/version.html", self._html_version)

    # ------------------------------------------------------------------
    # JSON endpoints
    # ------------------------------------------------------------------

    async def _health(self, request: web.Request) -> web.Response:
        data = self.metrics.to_dict(self.health_config.timeout_sec)
        return web.json_response(data, status=200 if data["status"] == "OK" else 503)

    async def _metrics(self, request: web.Request) -> web.Response:
        data = self.metrics.to_dict(self.health_config.timeout_sec)
        if self.csv_writer:
            data["csv"] = self.csv_writer.get_stats()
        if self.db_writer:
            data["sqlite"] = await self.db_writer.get_stats()
        if self.influx_writer:
            data["influxdb"] = self.influx_writer.get_stats()
        if self.mqtt_pub_writer:
            data["mqtt_publisher"] = self.mqtt_pub_writer.get_stats()
        return web.json_response(data)

    async def _prometheus(self, request: web.Request) -> web.Response:
        return web.Response(
            text=self.metrics.to_prometheus(self.health_config.timeout_sec),
            content_type="text/plain",
        )

    async def _nodes(self, request: web.Request) -> web.Response:
        return web.json_response({
            "nodes": {
                nid: {
                    "last_update": ts.isoformat() if ts else None,
                    "last_value": self.metrics.node_last_value.get(nid),
                    "update_count": self.metrics.node_update_count.get(nid, 0),
                    "mode": self._node_modes.get(nid, "unknown"),
                    "deadband": self._node_deadbands.get(nid),
                    "aggregation": self._node_aggregations.get(nid),
                }
                for nid, ts in self.metrics.node_last_update.items()
            }
        })

    async def _version(self, request: web.Request) -> web.Response:
        return web.json_response({
            "version": VERSION,
            "build_date": BUILD_DATE,
            "changelog": CHANGELOG,
        })

    # ------------------------------------------------------------------
    # HTML helpers
    # ------------------------------------------------------------------

    def _html_template(self, title: str, content: str, refresh: bool = True) -> str:
        refresh_meta = f'<meta http-equiv="refresh" content="{self.config.html_refresh_sec}">' if refresh else ''
        refresh_sec = self.config.html_refresh_sec
        return f"""<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    {refresh_meta}
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>{title} - OPC-UA Client</title>
    <style>
        * {{ box-sizing: border-box; }}
        body {{ font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
                margin: 0; padding: 20px; background-color: #f5f5f5; color: #333; }}
        .container {{ max-width: 1400px; margin: 0 auto; }}
        h1 {{ color: #2c3e50; margin-bottom: 10px; }}
        h2 {{ color: #34495e; border-bottom: 2px solid #3498db; padding-bottom: 10px; }}
        .nav {{ background: #2c3e50; padding: 10px 20px; border-radius: 8px; margin-bottom: 20px; }}
        .nav a {{ color: white; text-decoration: none; margin-right: 20px; padding: 5px 10px; border-radius: 4px; }}
        .nav a:hover, .nav a.active {{ background: #3498db; }}
        .card {{ background: white; padding: 20px; border-radius: 8px;
                 box-shadow: 0 2px 4px rgba(0,0,0,0.1); margin-bottom: 20px; }}
        .status-bar {{ display: flex; gap: 20px; flex-wrap: wrap; margin-bottom: 20px; }}
        .status-item {{ background: white; padding: 10px 20px; border-radius: 8px;
                        box-shadow: 0 2px 4px rgba(0,0,0,0.1); }}
        .status-item label {{ font-size: 12px; color: #666; text-transform: uppercase; }}
        .status-item .value {{ font-size: 18px; font-weight: bold; }}
        .status-ok {{ color: #28a745; }} .status-error {{ color: #dc3545; }}
        table {{ width: 100%; border-collapse: collapse; background: white; border-radius: 8px;
                 overflow: hidden; box-shadow: 0 2px 4px rgba(0,0,0,0.1); }}
        th, td {{ padding: 12px 15px; text-align: left; border-bottom: 1px solid #eee; }}
        th {{ background-color: #2c3e50; color: white; font-weight: 600;
              text-transform: uppercase; font-size: 12px; }}
        tr:hover {{ background-color: #f8f9fa; }}
        td.value {{ font-family: 'Consolas', monospace; font-weight: bold; color: #2980b9; }}
        code {{ background: #e9ecef; padding: 2px 6px; border-radius: 4px; font-size: 12px; }}
        pre {{ background: #2c3e50; color: #ecf0f1; padding: 20px; border-radius: 8px;
               overflow-x: auto; font-size: 13px; }}
        .badge {{ display: inline-block; padding: 4px 8px; border-radius: 4px; color: white;
                  font-size: 11px; font-weight: bold; text-transform: uppercase; }}
        .badge-ok {{ background-color: #28a745; }} .badge-error {{ background-color: #dc3545; }}
        .badge-warn {{ background-color: #ffc107; color: #333; }}
        .badge-sub {{ background-color: #28a745; }} .badge-poll {{ background-color: #17a2b8; }}
        .grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(300px, 1fr)); gap: 20px; }}
        .metric-card {{ background: white; padding: 15px; border-radius: 8px;
                        box-shadow: 0 2px 4px rgba(0,0,0,0.1); }}
        .metric-card h3 {{ margin: 0 0 10px 0; color: #2c3e50; font-size: 14px; text-transform: uppercase; }}
        .metric-value {{ font-size: 24px; font-weight: bold; color: #3498db; }}
        .refresh-info {{ text-align: center; color: #666; font-size: 12px; margin-top: 20px; }}
    </style>
</head>
<body>
    <div class="container">
        <nav class="nav">
            <a href="/">📊 Values</a>
            <a href="/health.html">❤️ Health</a>
            <a href="/metrics.html">📈 Metrics</a>
            <a href="/prometheus.html">📉 Prometheus</a>
            <a href="/nodes.html">🔗 Nodes</a>
            <a href="/version.html">🏷️ v{VERSION}</a>
            <span style="float:right;color:#95a5a6;">
                JSON: <a href="/health">/health</a> |
                <a href="/metrics">/metrics</a> |
                <a href="/prometheus">/prometheus</a> |
                <a href="/nodes">/nodes</a> |
                <a href="/version">/version</a>
            </span>
        </nav>
        {content}
        <p class="refresh-info">
            {'Auto-refresh every ' + str(refresh_sec) + ' seconds | ' if refresh else ''}
            Last update: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
        </p>
    </div>
</body>
</html>"""

    # ------------------------------------------------------------------
    # HTML page handlers
    # ------------------------------------------------------------------

    async def _html_values(self, request: web.Request) -> web.Response:
        status_data = self.metrics.to_dict(self.health_config.timeout_sec)
        status = status_data.get("status", "UNKNOWN")
        status_class = "status-ok" if status == "OK" else "status-error"
        conn_state = status_data.get("connection_state", "unknown")

        status_bar = f"""
        <div class="status-bar">
            <div class="status-item"><label>Status</label><div class="value {status_class}">{_h(status)}</div></div>
            <div class="status-item"><label>Connection</label><div class="value">{_h(conn_state)}</div></div>
            <div class="status-item"><label>Total Updates</label><div class="value">{status_data.get('total_updates', 0):,}</div></div>
            <div class="status-item"><label>Updates/sec</label><div class="value">{status_data.get('updates_per_second', 0):.1f}</div></div>
            <div class="status-item"><label>Errors/h</label>
                <div class="value {('status-error' if status_data.get('errors_last_hour', 0) > 0 else '')}">{status_data.get('errors_last_hour', 0)}</div>
            </div>
        </div>"""

        rows = []
        for nid, ts in sorted(self.metrics.node_last_update.items()):
            value = self.metrics.node_last_value.get(nid, "")
            count = self.metrics.node_update_count.get(nid, 0)
            mode = self._node_modes.get(nid, "unknown")
            ts_str = ts.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] if ts else "-"
            value_str = f"{value:.6f}" if isinstance(value, float) else (str(value) if value is not None else "-")
            mode_class = "badge-sub" if mode == "subscription" else "badge-poll"
            rows.append(f"""<tr><td><code>{_h(nid)}</code></td><td class="value">{_h(value_str)}</td>
                <td>{_h(ts_str)}</td><td><span class="badge {mode_class}">{_h(mode)}</span></td><td>{count:,}</td></tr>""")

        table = f"""<table><thead><tr><th>Node ID</th><th>Value</th><th>Timestamp</th>
            <th>Mode</th><th>Updates</th></tr></thead><tbody>
            {''.join(rows) if rows else '<tr><td colspan="5" style="text-align:center;color:#666;">No data yet...</td></tr>'}
            </tbody></table>"""

        html = self._html_template("Live Values", f"<h1>📊 Live Values</h1>{status_bar}{table}")
        return web.Response(text=html, content_type="text/html")

    async def _html_health(self, request: web.Request) -> web.Response:
        data = self.metrics.to_dict(self.health_config.timeout_sec)
        status = data.get("status", "UNKNOWN")
        status_class = "badge-ok" if status == "OK" else "badge-error"
        content = f"""
        <h1>❤️ Health Status</h1>
        <div class="card">
            <h2>Overall Status: <span class="badge {status_class}">{_h(status)}</span></h2>
            <div class="grid">
                <div class="metric-card"><h3>Connection State</h3><div class="metric-value">{_h(data.get('connection_state', 'unknown'))}</div></div>
                <div class="metric-card"><h3>Total Updates</h3><div class="metric-value">{data.get('total_updates', 0):,}</div></div>
                <div class="metric-card"><h3>Updates per Second</h3><div class="metric-value">{data.get('updates_per_second', 0):.2f}</div></div>
                <div class="metric-card"><h3>Errors (last hour)</h3>
                    <div class="metric-value {('status-error' if data.get('errors_last_hour', 0) > 0 else '')}">{data.get('errors_last_hour', 0)}</div></div>
                <div class="metric-card"><h3>Connection Lost Count</h3><div class="metric-value">{data.get('connection_losses', 0)}</div></div>
                <div class="metric-card"><h3>Reconnect Count</h3><div class="metric-value">{data.get('reconnects', 0)}</div></div>
                <div class="metric-card"><h3>Data Age (sec)</h3>
                    <div class="metric-value">{data.get('data_age_seconds', 0) or 0:.1f}</div></div>
            </div>
        </div>"""
        return web.Response(text=self._html_template("Health", content), content_type="text/html")

    async def _html_metrics(self, request: web.Request) -> web.Response:
        data = self.metrics.to_dict(self.health_config.timeout_sec)
        if self.csv_writer:
            data["csv"] = self.csv_writer.get_stats()
        if self.db_writer:
            data["sqlite"] = await self.db_writer.get_stats()
        if self.influx_writer:
            data["influxdb"] = self.influx_writer.get_stats()
        if self.mqtt_pub_writer:
            data["mqtt_publisher"] = self.mqtt_pub_writer.get_stats()

        proc = data.get("process", {}) or {}
        if proc.get("psutil_available"):
            rss_mb_str = f"{proc.get('rss_mb', 0):.1f}" if proc.get("rss_mb") is not None else "-"
            cpu_str = f"{proc.get('cpu_percent', 0):.1f}" if proc.get("cpu_percent") is not None else "-"
            threads_str = str(proc.get("num_threads", "-"))
            fds_str = str(proc.get("num_fds", "-"))
            process_section = f"""
        <div class="card"><h2>🖥️ Process</h2><div class="grid">
            <div class="metric-card"><h3>RSS Memory</h3><div class="metric-value">{rss_mb_str} MB</div></div>
            <div class="metric-card"><h3>CPU</h3><div class="metric-value">{cpu_str} %</div></div>
            <div class="metric-card"><h3>Threads</h3><div class="metric-value">{threads_str}</div></div>
            <div class="metric-card"><h3>Open FDs</h3><div class="metric-value">{fds_str}</div></div>
        </div></div>"""
        else:
            process_section = ""

        sections = [process_section + f"""
        <div class="card"><h2>🔌 Connection</h2><div class="grid">
            <div class="metric-card"><h3>State</h3><div class="metric-value">{_h(data.get('connection_state', 'unknown'))}</div></div>
            <div class="metric-card"><h3>Lost Count</h3><div class="metric-value">{data.get('connection_losses', 0)}</div></div>
            <div class="metric-card"><h3>Reconnects</h3><div class="metric-value">{data.get('reconnects', 0)}</div></div>
        </div></div>
        <div class="card"><h2>📈 Data</h2><div class="grid">
            <div class="metric-card"><h3>Total Updates</h3><div class="metric-value">{data.get('total_updates', 0):,}</div></div>
            <div class="metric-card"><h3>Updates/sec</h3><div class="metric-value">{data.get('updates_per_second', 0):.2f}</div></div>
            <div class="metric-card"><h3>Nodes Tracked</h3><div class="metric-value">{len(self.metrics.node_last_update)}</div></div>
            <div class="metric-card"><h3>Errors (1h)</h3><div class="metric-value">{data.get('errors_last_hour', 0)}</div></div>
        </div></div>"""]

        if "csv" in data:
            csv_data = data["csv"]
            files_info = "".join(
                f"""<div class="metric-card"><h3>{ftype}</h3>
                <div style="font-size:12px;">Path: <code>{finfo.get('path', '-')}</code><br>
                Cache: {finfo.get('cache_size', 0)} | Dirty: {finfo.get('dirty', False)}</div></div>"""
                for ftype, finfo in csv_data.get("files", {}).items()
            )
            sections.append(f'<div class="card"><h2>📄 CSV Storage</h2><div class="grid">{files_info}</div></div>')

        if "sqlite" in data:
            db = data["sqlite"]
            sections.append(f"""<div class="card"><h2>🗄️ SQLite Database</h2><div class="grid">
                <div class="metric-card"><h3>Current Table</h3><div style="font-size:14px;"><code>{db.get('current_table', '-')}</code></div></div>
                <div class="metric-card"><h3>Records (current)</h3><div class="metric-value">{db.get('current_table_records', 0):,}</div></div>
                <div class="metric-card"><h3>Total Tables</h3><div class="metric-value">{db.get('total_tables', 0)}</div></div>
                <div class="metric-card"><h3>Queue Size</h3><div class="metric-value">{db.get('queue_size', 0)}</div></div>
                <div class="metric-card"><h3>Total Inserts</h3><div class="metric-value">{db.get('total_inserts', 0):,}</div></div>
                <div class="metric-card"><h3>DB Size</h3><div class="metric-value">{db.get('db_size_mb', 0)} MB</div></div>
            </div></div>""")

        if "influxdb" in data:
            influx = data["influxdb"]
            badge = '<span class="badge badge-ok">connected</span>' if influx.get('connected') else '<span class="badge badge-error">disconnected</span>'
            sections.append(f"""<div class="card"><h2>📊 InfluxDB</h2><div class="grid">
                <div class="metric-card"><h3>Status</h3><div>{badge}</div></div>
                <div class="metric-card"><h3>URL</h3><div style="font-size:12px;"><code>{influx.get('url', '-')}</code></div></div>
                <div class="metric-card"><h3>Bucket</h3><div style="font-size:14px;"><code>{influx.get('bucket', '-')}</code></div></div>
                <div class="metric-card"><h3>Queue Size</h3><div class="metric-value">{influx.get('queue_size', 0)}</div></div>
                <div class="metric-card"><h3>Total Writes</h3><div class="metric-value">{influx.get('total_writes', 0):,}</div></div>
                <div class="metric-card"><h3>Total Errors</h3><div class="metric-value">{influx.get('total_errors', 0)}</div></div>
            </div></div>""")

        if "mqtt_publisher" in data:
            mp = data["mqtt_publisher"]
            mp_badge = '<span class="badge badge-ok">connected</span>' if mp.get('connected') else '<span class="badge badge-error">disconnected</span>'
            sections.append(f"""<div class="card"><h2>📡 MQTT Publisher</h2><div class="grid">
                <div class="metric-card"><h3>Status</h3><div>{mp_badge}</div></div>
                <div class="metric-card"><h3>Broker</h3><div style="font-size:14px;"><code>{mp.get('host', '-')}:{mp.get('port', '-')}</code></div></div>
                <div class="metric-card"><h3>Topic Template</h3><div style="font-size:12px;"><code>{mp.get('topic_template', '-')}</code></div></div>
                <div class="metric-card"><h3>Payload</h3><div style="font-size:14px;">{mp.get('payload_format', '-')} | qos={mp.get('qos', 0)} | retain={mp.get('retain', False)}</div></div>
                <div class="metric-card"><h3>Queue Size</h3><div class="metric-value">{mp.get('queue_size', 0)}</div></div>
                <div class="metric-card"><h3>Total Writes</h3><div class="metric-value">{mp.get('total_writes', 0):,}</div></div>
                <div class="metric-card"><h3>Total Errors</h3><div class="metric-value">{mp.get('total_errors', 0)}</div></div>
            </div></div>""")

        content = f"<h1>📈 Metrics</h1>{''.join(sections)}"
        return web.Response(text=self._html_template("Metrics", content), content_type="text/html")

    async def _html_prometheus(self, request: web.Request) -> web.Response:
        prom_text = self.metrics.to_prometheus(self.health_config.timeout_sec)
        content = f"""<h1>📉 Prometheus Metrics</h1>
        <div class="card"><h2>Raw Prometheus Format</h2>
        <p>Endpoint: <a href="/prometheus"><code>/prometheus</code></a></p>
        <pre>{prom_text}</pre></div>"""
        return web.Response(text=self._html_template("Prometheus", content), content_type="text/html")

    async def _html_nodes(self, request: web.Request) -> web.Response:
        rows = []
        for nid, ts in sorted(self.metrics.node_last_update.items()):
            value = self.metrics.node_last_value.get(nid, "")
            count = self.metrics.node_update_count.get(nid, 0)
            mode = self._node_modes.get(nid, "unknown")
            ts_str = ts.isoformat() if ts else "-"
            value_str = f"{value:.6f}" if isinstance(value, float) else (str(value) if value is not None else "-")
            mode_class = "badge-sub" if mode == "subscription" else "badge-poll"
            db = self._node_deadbands.get(nid)
            db_str = f"{db['type']} ({db['value']})" if db else "-"
            agg = self._node_aggregations.get(nid)
            agg_str = f"{agg['type']} / {agg['interval']}" if agg else "-"
            rows.append(f"""<tr><td><code>{_h(nid)}</code></td><td class="value">{_h(value_str)}</td>
                <td>{_h(ts_str)}</td><td><span class="badge {mode_class}">{_h(mode)}</span></td>
                <td>{count:,}</td><td>{_h(db_str)}</td><td>{_h(agg_str)}</td></tr>""")

        content = f"""<h1>🔗 Node Details</h1>
        <div class="card"><p>Total nodes: <strong>{len(self.metrics.node_last_update)}</strong></p></div>
        <table><thead><tr><th>Node ID</th><th>Last Value</th><th>Last Update</th>
            <th>Mode</th><th>Updates</th><th>Deadband</th><th>Aggregation</th></tr></thead>
        <tbody>{''.join(rows) if rows else '<tr><td colspan="7" style="text-align:center;color:#666;">No nodes configured...</td></tr>'}</tbody></table>"""
        return web.Response(text=self._html_template("Nodes", content), content_type="text/html")

    async def _html_version(self, request: web.Request) -> web.Response:
        cl_sections = []
        for entry in CHANGELOG:
            changes_html = "".join(f"<li>{_h(c)}</li>" for c in entry["changes"])
            cl_sections.append(f"""
            <div class="card">
                <h2>v{_h(entry['version'])} <span style="font-size:14px;color:#666;font-weight:normal;">— {_h(entry['date'])}</span></h2>
                <ul style="margin:0;padding-left:20px;line-height:1.8;">{changes_html}</ul>
            </div>""")

        content = f"""
        <h1>🏷️ Version</h1>
        <div class="status-bar">
            <div class="status-item">
                <label>Version</label>
                <div class="value">{VERSION}</div>
            </div>
            <div class="status-item">
                <label>Build Date</label>
                <div class="value">{BUILD_DATE}</div>
            </div>
            <div class="status-item">
                <label>Uptime</label>
                <div class="value">{round(self.metrics.uptime_seconds / 3600, 2)} h</div>
            </div>
        </div>
        <h2 style="color:#34495e;border-bottom:2px solid #3498db;padding-bottom:10px;">Changelog</h2>
        {''.join(cl_sections)}"""
        return web.Response(text=self._html_template("Version", content, refresh=False), content_type="text/html")

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        self.runner = web.AppRunner(self.app)
        await self.runner.setup()
        site = web.TCPSite(self.runner, self.config.host, self.config.port)
        await site.start()
        endpoints = "/health, /metrics, /prometheus, /nodes, /version"
        if self.config.html_enabled:
            endpoints += " (+ .html versions)"
        self.logger.info(
            f"REST API v{VERSION}: http://{self.config.host}:{self.config.port} [{endpoints}]"
        )

    async def stop(self) -> None:
        if self.runner:
            await self.runner.cleanup()

"""
core/utils.py
Constants, OPC-UA status codes, and shared utility functions.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

VERSION = "2.2.0"
BUILD_DATE = "2026-06-01"

# ---------------------------------------------------------------------------
# Changelog — each entry is a released version.
# Add a new entry here (at the top of the list) every time the version bumps.
# Entries are served verbatim by the /version REST endpoint.
# ---------------------------------------------------------------------------
CHANGELOG = [
    {
        "version": "2.2.0",
        "date": "2026-06-01",
        "changes": [
            "Reliability — SQLite writer now keeps a persistent connection; "
            "per-connection PRAGMAs (synchronous, cache_size, mmap_size) apply "
            "to every flush instead of being silently discarded",
            "Reliability — daily cleanup_task issues PRAGMA wal_checkpoint(TRUNCATE) "
            "to keep the WAL file bounded under sustained writes with daily_tables=true",
            "Reliability — Siemens / Modbus / MQTT clients now call the correct "
            "writer APIs and use record_error() / record_update() instead of raw "
            "counter increments (the previous code crashed on the first sink write)",
            "Reliability — OPC-UA polling cache now demotes quality to "
            "Uncertain_LastUsableValue when the subscription stops refreshing a node",
            "Reliability — initial_read uses return_exceptions=True and a 30s total "
            "timeout so one bad node or slow server can never block startup",
            "Reliability — shutdown drain loops cap at 5 attempts; a permanently "
            "broken writer no longer prevents the process from exiting",
            "Reliability — run_with_watchdog restart-window check fixed "
            "(timedelta.total_seconds() instead of .seconds)",
            "Performance — aggregation, InfluxDB, and CSV writers release their "
            "locks before doing I/O; concurrent ingestion is no longer serialised",
            "Performance — MQTT subscriber topic matching split into exact O(1) "
            "lookup + pre-split wildcard table; topic strings split once per message",
            "Performance — polling/subscription throttles use time.monotonic() "
            "(immune to NTP clock steps)",
            "Performance — JSON exporter offloads json.dump to the executor so "
            "large snapshots don't stall the event loop",
            "Memory — AggregationBuffer capped at 10,000 samples per window; "
            "Metrics.prune_stale_nodes() drops per-node entries older than 24h "
            "(hourly, from heartbeat) so browse_children churn doesn't accumulate",
            "Observability — /metrics, /prometheus, and the HTML dashboard now "
            "report process RSS, CPU, threads, and open FDs via optional psutil",
            "Observability — REST HTML pages HTML-escape all tag names, values, "
            "and changelog entries (closes a stored-XSS vector on the dashboard)",
            "Operations — full systemd Type=notify integration: READY=1 after "
            "startup, WATCHDOG=1 every WatchdogSec/2, STOPPING=1 on shutdown. "
            "No new dependency (raw $NOTIFY_SOCKET datagram)",
            "Operations — InfluxDBConfig.quality_as_field option emits quality "
            "as a non-indexed field to bound series cardinality",
        ],
    },
    {
        "version": "2.1.0",
        "date": "2026-05-28",
        "changes": [
            "Multi-server OPC-UA: connect to multiple servers simultaneously; "
            "per-server security, reconnect config, and node file",
            "Complex OPC-UA types — array expansion: flatten (named elements), "
            "json (single blob), first (index-0 only)",
            "Complex OPC-UA types — struct field extraction: "
            "auto-discover all fields or specify an explicit list",
            "Complex OPC-UA types — enum mapping: "
            "integer → string label via per-node enum_map",
            "Complex OPC-UA types — Object node auto-browse: "
            "discover Variable children at startup; re-browse on reconnect",
            "New core/value_expander.py: flatten-at-the-boundary pipeline stage",
        ],
    },
    {
        "version": "2.0.1",
        "date": "2025-05-05",
        "changes": [
            "MQTT publisher sink: forward values to any MQTT broker",
            "Per-node InfluxDB and MQTT publish rate overrides "
            "(influxdb_polling_interval_ms / mqtt_polling_interval_ms)",
            "Prometheus metrics endpoint (/prometheus)",
            "HTML dashboard: live values, health, metrics, Prometheus, nodes pages",
            "Global reconnect defaults with per-protocol overrides",
        ],
    },
    {
        "version": "2.0.0",
        "date": "2025-04-23",
        "changes": [
            "Modbus TCP source (AutomationDirect Productivity Series via pymodbus)",
            "MQTT subscriber source (aiomqtt; MQTT 3.1 / 3.1.1 / 5.0; TLS / mTLS)",
            "InfluxDB 2.x sink with ingest-timestamp option and client-side sampling",
            "Axeda / ThingWorx Thrift sink (TCP / TLS / named pipe / Unix socket)",
            "REST API: /health, /metrics, /nodes JSON endpoints",
            "Time-window aggregation (avg / min / max / sum / count / first / last)",
            "Deadband filtering for OPC-UA, Siemens S7, Modbus, and MQTT tags",
        ],
    },
]

TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S.%f"

# OPC UA Status Codes - immutable at module level
OPC_STATUS_CODES: Dict[int, str] = {
    0x00000000: "Good",
    0x00400000: "Uncertain",
    0x80000000: "Bad",
    0x80010000: "BadUnexpectedError",
    0x80020000: "BadInternalError",
    0x80030000: "BadOutOfMemory",
    0x80040000: "BadResourceUnavailable",
    0x80050000: "BadCommunicationError",
    0x800C0000: "BadTimeout",
    0x800D0000: "BadServiceUnsupported",
    0x800F0000: "BadServerNotConnected",
    0x80100000: "BadServerHalted",
    0x80210000: "BadUserAccessDenied",
    0x80340000: "BadNodeIdInvalid",
    0x80350000: "BadNodeIdUnknown",
    0x803B0000: "BadNotReadable",
    0x80900000: "BadNotConnected",
    0x80910000: "BadDeviceFailure",
    0x80920000: "BadSensorFailure",
    0x80930000: "BadOutOfService",
}


def format_timestamp(ts: Optional[datetime] = None) -> str:
    """Formats timestamp consistently - optimized for hot path."""
    if ts is None:
        ts = datetime.now(timezone.utc)
    elif ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts.strftime(TIMESTAMP_FORMAT)[:-3]


def get_status_code_name(status_code: Any) -> str:
    """Converts OPC UA StatusCode to name - optimized lookup."""
    try:
        if hasattr(status_code, 'name') and status_code.name:
            return status_code.name
        if isinstance(status_code, str):
            return status_code
        code_value = getattr(status_code, 'value', None) or int(status_code)
        return OPC_STATUS_CODES.get(code_value, f"Unknown(0x{code_value:08X})")
    except Exception:
        return str(status_code)


def is_good_status(status_code: Any) -> bool:
    """Checks if status is Good (top 2 bits = 00)."""
    try:
        value = getattr(status_code, 'value', None) or int(status_code)
        return (value & 0xC0000000) == 0
    except Exception:
        return isinstance(status_code, str) and status_code.startswith("Good")


def make_timestamp_trigger_filter() -> Any:
    """
    Build a DataChangeFilter that fires on every SourceTimestamp change, not only
    on value change. Lets servers like Kepware deliver one notification per scan
    cycle even when the underlying value is unchanged — required to populate
    InfluxDB at the configured polling rate when use_ingest_timestamp=False.
    """
    from asyncua import ua  # local import: keeps core/utils import-light
    f = ua.DataChangeFilter()
    f.Trigger = ua.DataChangeTrigger.StatusValueTimestamp
    f.DeadbandType = 0
    f.DeadbandValue = 0.0
    return f


def resolve_mqtt_protocol(version: str) -> Any:
    """
    Translate a config string ("3.1" | "3.1.1" | "5.0") into the paho-mqtt
    enum value that aiomqtt.Client(protocol=...) expects.

    Raises ValueError on unknown input. Imports paho lazily so projects that
    don't use MQTT don't pull it in.
    """
    from paho.mqtt.client import MQTTv31, MQTTv311, MQTTv5
    table = {
        "3.1":   MQTTv31,
        "3.1.1": MQTTv311,
        "311":   MQTTv311,
        "3":     MQTTv311,
        "5":     MQTTv5,
        "5.0":   MQTTv5,
        "v5":    MQTTv5,
    }
    key = (version or "3.1.1").strip().lower().lstrip("v")
    if key not in table:
        raise ValueError(
            f"Unknown MQTT protocol_version '{version}'. "
            "Use '3.1', '3.1.1', or '5.0'."
        )
    return table[key]


def load_json_file(path: str) -> Dict[str, Any]:
    """Loads JSON with clear error messages."""
    file_path = Path(path)
    if not file_path.exists():
        raise FileNotFoundError(f"Configuration file not found: {path}")
    try:
        return json.loads(file_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as e:
        raise ValueError(f"Invalid JSON in {path}: {e}") from e

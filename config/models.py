"""
config/models.py
All configuration dataclasses.  These are plain data containers with no
business logic – loaded once at startup by config/loader.py.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List

from core.enums import (
    NodeMode, DeadbandType, AggregationType, AggregationInterval,
    SiemensDataType, SiemensArea,
)


# ---------------------------------------------------------------------------
# Node-level config
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class DeadbandConfig:
    """Deadband filter configuration."""
    type: DeadbandType = DeadbandType.NONE
    value: float = 0.0


@dataclass(frozen=True)
class AggregationConfig:
    """Aggregation configuration."""
    type: AggregationType = AggregationType.NONE
    interval: AggregationInterval = AggregationInterval.HOUR
    custom_seconds: int = 60
    align_to_interval: bool = True

    @property
    def interval_seconds(self) -> int:
        if self.interval == AggregationInterval.MINUTE:
            return 60
        elif self.interval == AggregationInterval.HOUR:
            return 3600
        elif self.interval == AggregationInterval.DAY:
            return 86400
        else:
            return self.custom_seconds


@dataclass(frozen=True)
class NodeConfig:
    """Single OPC-UA node configuration."""
    node_id: str
    name: str
    mode: NodeMode = NodeMode.SUBSCRIPTION
    polling_interval_ms: int = 500
    deadband: DeadbandConfig = field(default_factory=DeadbandConfig)
    aggregation: AggregationConfig = field(default_factory=AggregationConfig)
    # Optional: InfluxDB-specific polling interval override (per-node sampling)
    influxdb_polling_interval_ms: int = 0  # 0 = use polling_interval_ms (no override)
    # Optional: MQTT publisher (sink) interval override. Same semantics as
    # influxdb_polling_interval_ms — 0 = no override, < polling_interval_ms
    # speeds up the loop and throttles the slow sinks (CSV/DB/Thrift),
    # > polling_interval_ms throttles MQTT-pub publishing only.
    mqtt_polling_interval_ms: int = 0
    # Which OPC-UA server this node belongs to (matches OpcuaServerConfig.server_id).
    # "default" preserves backward-compatible single-server behaviour.
    server_id: str = "default"

    # -----------------------------------------------------------------------
    # Complex-structure expansion  (all default to "scalar / off" so that
    # existing single-value nodes are completely unaffected at zero cost)
    # -----------------------------------------------------------------------

    # How to handle a node that returns a Python list/tuple value:
    #   "scalar"  – pass through as-is (default; logs a warning if a list
    #               is actually received, then stores it as JSON)
    #   "flatten" – expand to N scalar readings, one per element
    #   "json"    – serialise the entire list to a JSON string
    #   "first"   – take element [0] only
    array_mode: str = "scalar"

    # Custom names for the expanded elements when array_mode="flatten".
    # If empty the auto-names "Name[0]", "Name[1]", … are used.
    # Must be a tuple (not list) because NodeConfig is frozen=True.
    array_names: tuple = ()

    # Field names to extract from a decoded OPC-UA struct (asyncua @dataclass).
    # Empty tuple → auto-discover all repr=True fields via dataclasses.fields().
    # Only used when the node value is a decoded struct (ExtensionObject).
    struct_fields: tuple = ()

    # Integer → string label mapping for enumeration nodes.
    # Stored as a tuple of (key, label) pairs so the frozen dataclass can
    # hold a computed default.  The loader converts {"0":"Off","1":"On"} to
    # (("0","Off"),("1","On")).
    #
    # Thrift type note: expanded enum labels are stored as TDataType.String.
    # Numeric values (bool → Digital, float-coercible → Analog) pass through
    # _make_data_item() in the Thrift writer unchanged.
    enum_map: tuple = ()

    # When True, treat node_id as an OPC-UA Object node and browse its
    # Variable children at connection startup, injecting each as a concrete
    # polling/subscription NodeConfig.  The parent entry is not read itself.
    browse_children: bool = False

    # Maximum browse recursion depth (1 = direct children only).
    browse_depth: int = 1

    # Which child node classes to collect while browsing:
    #   "variables" – only NodeClass.Variable children (default)
    #   "all"       – Variable + Object children (Objects browsed recursively
    #                 up to browse_depth)
    browse_filter: str = "variables"


# ---------------------------------------------------------------------------
# Application-level config
# ---------------------------------------------------------------------------

@dataclass
class OpcuaServerConfig:
    """Per-server OPC-UA connection configuration."""
    server_id: str                          # "default", "press_line", etc.
    server_url: str
    subscription_ms: int = 500
    session_timeout_ms: int = 3600000
    secure_channel_timeout_ms: int = 3600000
    request_timeout_ms: int = 10000
    keepalive_interval_sec: int = 30
    log_values_to_console: bool = False
    security: Dict[str, Any] = field(default_factory=dict)
    initial_reconnect_delay: float = 5.0
    max_reconnect_delay: float = 60.0
    reconnect_backoff_multiplier: float = 1.5
    polling_read_timeout_sec: float = 5.0
    polling_stats_interval_sec: int = 60
    polling_startup_delay_sec: float = 2.0
    nodes_file: str = ""   # empty = use the global nodes file


@dataclass
class OPCUAConfig:
    """Wrapper for one or more OPC-UA server configurations."""
    servers: List[OpcuaServerConfig] = field(default_factory=list)

    @property
    def log_values_to_console(self) -> bool:
        """True if any server enables console logging."""
        return any(s.log_values_to_console for s in self.servers)


@dataclass
class DatabaseConfig:
    """SQLite database settings."""
    enabled: bool = False
    file: str = "data/opcua.db"
    table_prefix: str = "opcua_values"
    daily_tables: bool = True
    retention_days: int = 7
    cleanup_time: str = "02:00"
    batch_size: int = 500
    flush_interval_sec: float = 10.0
    store_all_changes: bool = True
    wal_mode: bool = True
    synchronous: str = "NORMAL"
    cache_size_kb: int = 32768
    max_queue_size: int = 10000


@dataclass
class CSVConfig:
    """CSV output settings."""
    enabled: bool = False
    file: str = "data/opcua.csv"
    flush_interval_sec: float = 2.0


@dataclass
class HealthConfig:
    """Health monitoring settings."""
    timeout_sec: int = 5
    heartbeat_interval_sec: int = 60
    json_export_enabled: bool = False
    json_export_dir: str = "data/health"
    json_export_interval_sec: int = 10
    # systemd watchdog integration
    # ----------------------------
    # "auto"     – ping systemd iff $NOTIFY_SOCKET and $WATCHDOG_USEC are set
    #              by the service manager. No-op otherwise.  (default)
    # "enabled"  – force-enable.  Fails loudly at startup if the env vars are
    #              missing — useful in CI to catch unit-file regressions.
    # "disabled" – never schedule the watchdog task even when running under
    #              systemd.  Use when you want systemd to start the service
    #              but not kill it on stalls (e.g. for debugging).
    systemd_watchdog_mode: str = "auto"
    # Manual override for the ping cadence.  0 = derive from $WATCHDOG_USEC/2
    # (recommended — pairs the cadence to whatever the unit file sets).
    # >0   = ping every N seconds regardless of the systemd setting.  Use only
    #        if you can't change the unit file but want a different rate.
    systemd_watchdog_interval_sec: float = 0.0


@dataclass
class LoggingConfig:
    """Logging configuration."""
    file: str = "logs/opcua.log"
    backup_count: int = 30
    default_level: str = "INFO"
    daily_levels: Dict[str, str] = field(default_factory=dict)


@dataclass
class RESTConfig:
    """REST API settings."""
    host: str = "0.0.0.0"
    port: int = 8081
    html_enabled: bool = False
    html_refresh_sec: int = 5


@dataclass
class InfluxDBConfig:
    """InfluxDB 2.x settings."""
    enabled: bool = False
    url: str = "http://localhost:8086"
    token: str = ""
    org: str = "my-org"
    bucket: str = "opcua"
    measurement: str = "opcua_values"
    batch_size: int = 500
    flush_interval_sec: float = 10.0
    max_queue_size: int = 10000
    timeout_ms: int = 10000
    # When true, ignore the source/PLC timestamp and stamp every point with the
    # gateway's current UTC time at enqueue. Prevents InfluxDB upserts on tags
    # whose value (and therefore SourceTimestamp) does not change between polls.
    use_ingest_timestamp: bool = False
    # InfluxDB indexes all tag values into the series cardinality. quality strings
    # like "Good", "Uncertain_LastUsableValue", "Bad_NoData", "Bad_ReadFailed"
    # create distinct series per tag value combination, ballooning the index size
    # over months. Set quality_as_field=True to emit quality as a (non-indexed)
    # string field instead. The trade-off: querying by quality requires a field
    # filter rather than a tag filter (slower for large datasets but no index
    # cost). Existing Influx dashboards that filter on the "quality" tag must be
    # updated. Default False preserves the historical schema.
    quality_as_field: bool = False


@dataclass
class ThriftConfig:
    """Axeda / ThingWorx Thrift writer settings."""
    enabled: bool = False
    host: str = "localhost"
    port: int = 9089
    transport: str = "tls"           # tcp | tls | pipe | unix
    named_pipe: str = r"axeda\agent\ThriftServer"
    unix_socket_path: str = "/tmp/ThriftServer"
    notify_socket_path: str = "/tmp/ThriftNotification"
    timeout_seconds: int = 10
    tls_enabled: bool = False
    ca_cert: str = ""
    client_cert: str = ""
    client_key: str = ""
    username: str = ""
    password: str = ""
    device_model: str = ""
    device_serial: str = ""
    batch_size: int = 50
    flush_interval_sec: float = 5.0
    max_queue_size: int = 5000
    reconnect_interval_sec: float = 15.0
    health_check_interval_sec: float = 30.0


# ---------------------------------------------------------------------------
# Siemens S7 / snap7 config
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class SiemensNodeConfig:
    """
    A single Siemens S7 tag address.

    The combination of (area, db_number, byte_offset) uniquely identifies
    a memory location in the PLC.  For BOOL tags, bit_offset selects the
    individual bit within the addressed byte.

    PLC TIA Portal setup requirements:
      - DB must have "Optimized block access" DISABLED
      - CPU must allow PUT/GET communication (Protection & Security)
    """
    name: str
    area: SiemensArea = SiemensArea.DB         # DB | M | I | Q
    db_number: int = 1                          # ignored unless area == DB
    byte_offset: int = 0
    data_type: SiemensDataType = SiemensDataType.REAL
    bit_offset: int = 0                         # only used for BOOL
    polling_interval_ms: int = 1000
    deadband: DeadbandConfig = field(default_factory=DeadbandConfig)
    aggregation: AggregationConfig = field(default_factory=AggregationConfig)

    @property
    def read_size(self) -> int:
        """Number of bytes that must be read from the PLC for this tag."""
        return self.data_type.byte_size


@dataclass
class SiemensConfig:
    """Siemens S7 Ethernet client settings (python-snap7)."""
    enabled: bool = False
    host: str = "192.168.0.1"
    rack: int = 0
    slot: int = 1
    port: int = 102                        # ISO-on-TCP port (always 102 for S7)
    connect_timeout_sec: float = 5.0
    initial_reconnect_delay: float = 5.0
    max_reconnect_delay: float = 60.0
    reconnect_backoff_multiplier: float = 1.5
    log_values_to_console: bool = False
    nodes_file: str = "siemens_nodes.json"

# ---------------------------------------------------------------------------
# Modbus TCP config  (pymodbus AsyncModbusTcpClient + JSON tag file)
# ---------------------------------------------------------------------------

@dataclass
class ModbusConfig:
    """
    Modbus TCP client settings (pymodbus AsyncModbusTcpClient).

    Tags are defined in a JSON file (modbus_tags.json) with full control over
    register address, data type, per-tag polling interval, and per-tag deadband.
    No external tool export is required – edit the JSON directly.

    Register address conventions (standard Modbus):
      00001 – 09999  Coils              (BOOL, read/write)
      10001 – 19999  Discrete Inputs    (BOOL, read-only)
      30001 – 39999  Input Registers    (INT/UINT/FLOAT, read-only)
      40001 – 49999  Holding Registers  (INT/UINT/FLOAT/DINT/DWORD, read/write)
    """
    enabled: bool = False
    host: str = "192.168.0.10"
    port: int = 502
    slave_id: int = 1                         # Modbus unit / slave ID
    tags_file: str = "modbus_tags.json"
    byte_order: str = "big"                   # "big" | "little" (word order for 32-bit types)
    initial_reconnect_delay: float = 5.0
    max_reconnect_delay: float = 60.0
    reconnect_backoff_multiplier: float = 1.5
    log_values_to_console: bool = False


# ---------------------------------------------------------------------------
# MQTT config  (aiomqtt / paho-mqtt v2)
# ---------------------------------------------------------------------------

@dataclass
class MQTTConfig:
    """
    MQTT subscriber settings.

    Connection
    ──────────
    host / port         Broker address.  1883 = plain TCP, 8883 = TLS.
    client_id           Empty string → auto-generate a unique client ID.
    keepalive_seconds   PINGREQ interval to keep the broker connection alive.
    timeout_seconds     Socket connect/read timeout.
    qos                 Quality of Service level: 0, 1, or 2.

    Authentication
    ──────────────
    username / password Leave empty for anonymous brokers.
    tls_enabled         Enable TLS encryption (port usually 8883).
    ca_cert             Path to CA cert for server verification (empty = no verify).
    client_cert / key   Paths for mutual TLS (mTLS) client authentication.

    Reconnect
    ─────────
    initial_reconnect_delay      First retry wait in seconds.
    max_reconnect_delay          Maximum wait cap (exponential back-off).
    reconnect_backoff_multiplier Multiply delay by this on each failed attempt.
    """
    enabled:                      bool  = False
    host:                         str   = "localhost"
    port:                         int   = 1883
    client_id:                    str   = ""
    keepalive_seconds:            int   = 60
    timeout_seconds:              float = 10.0
    qos:                          int   = 1
    protocol_version:             str   = "3.1.1"   # "3.1" | "3.1.1" | "5.0"
    tags_file:                    str   = "mqtt_tags.json"
    username:                     str   = ""
    password:                     str   = ""
    tls_enabled:                  bool  = False
    ca_cert:                      str   = ""
    client_cert:                  str   = ""
    client_key:                   str   = ""
    initial_reconnect_delay:      float = 5.0
    max_reconnect_delay:          float = 120.0
    reconnect_backoff_multiplier: float = 2.0
    log_values_to_console:        bool  = False


# ---------------------------------------------------------------------------
# MQTT publisher (sink) config  (aiomqtt — same dependency as the source side)
# ---------------------------------------------------------------------------

@dataclass
class MQTTPublisherConfig:
    """
    MQTT publisher (sink) settings.

    Topic template
    ──────────────
    Variables available in `topic_template`:
      {source}   sub | poll | agg | s7 | mb | mqtt
      {name}     bare tag name
      {tag_key}  full prefixed key as stored ("s7:Tank_Level", …)

    Payload format
    ──────────────
      "json"  {"name", "value", "timestamp", "quality", "source"}
      "raw"   stringified value only

    Reconnect uses the same shared schema as the other protocols
    (defaults.reconnect / mqtt_publisher.reconnect overrides).
    """
    enabled:                      bool  = False
    host:                         str   = "localhost"
    port:                         int   = 1883
    client_id:                    str   = ""
    keepalive_seconds:            int   = 60
    timeout_seconds:              float = 10.0
    qos:                          int   = 0
    retain:                       bool  = False
    protocol_version:             str   = "3.1.1"   # "3.1" | "3.1.1" | "5.0"

    topic_template:               str   = "plc/{source}/{name}"
    payload_format:               str   = "json"     # "json" | "raw"
    include_timestamp:            bool  = True
    include_quality:              bool  = True

    username:                     str   = ""
    password:                     str   = ""
    tls_enabled:                  bool  = False
    ca_cert:                      str   = ""
    client_cert:                  str   = ""
    client_key:                   str   = ""

    batch_size:                   int   = 100
    flush_interval_sec:           float = 1.0
    max_queue_size:               int   = 5000

    initial_reconnect_delay:      float = 5.0
    max_reconnect_delay:          float = 120.0
    reconnect_backoff_multiplier: float = 2.0

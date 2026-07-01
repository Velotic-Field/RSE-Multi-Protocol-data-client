"""
config/loader.py
AppConfig – the top-level configuration object.

Includes:
- AppConfig dataclass (holds all sub-configs + node list)
- from_files() factory that loads config.json + opc_nodes.json
- Validation and node-config parsing helpers
- Derived views via cached_property (nodes_by_id, subscription_nodes, …)
"""

from __future__ import annotations

from dataclasses import dataclass, field
from functools import cached_property
from typing import Any, Dict, List

from config.models import (
    OPCUAConfig, OpcuaServerConfig, DatabaseConfig, CSVConfig, HealthConfig,
    LoggingConfig, RESTConfig, InfluxDBConfig, ThriftConfig,
    SiemensConfig, SiemensNodeConfig, ModbusConfig, MQTTConfig,
    MQTTPublisherConfig,
    NodeConfig, DeadbandConfig, AggregationConfig,
)
from core.enums import (
    NodeMode, DeadbandType, AggregationType, AggregationInterval,
    SiemensDataType, SiemensArea,
)
from core.utils import load_json_file


@dataclass
class AppConfig:
    """
    Complete application configuration.

    Build with AppConfig.from_files(config_path, nodes_path).
    """
    opcua: OPCUAConfig
    database: DatabaseConfig
    csv: CSVConfig
    influxdb: InfluxDBConfig
    thrift: ThriftConfig
    health: HealthConfig
    logging: LoggingConfig
    rest: RESTConfig
    nodes: List[NodeConfig]
    siemens: SiemensConfig = field(default_factory=SiemensConfig)
    siemens_nodes: List[SiemensNodeConfig] = field(default_factory=list)
    modbus: ModbusConfig = field(default_factory=ModbusConfig)
    mqtt: MQTTConfig = field(default_factory=MQTTConfig)
    mqtt_publisher: MQTTPublisherConfig = field(default_factory=MQTTPublisherConfig)

    # ------------------------------------------------------------------
    # Derived views – computed once and cached
    # ------------------------------------------------------------------

    @cached_property
    def nodes_by_id(self) -> Dict[str, NodeConfig]:
        return {n.node_id: n for n in self.nodes}

    @cached_property
    def subscription_nodes(self) -> Dict[str, NodeConfig]:
        return {n.node_id: n for n in self.nodes if n.mode == NodeMode.SUBSCRIPTION}

    @cached_property
    def polling_nodes(self) -> Dict[str, NodeConfig]:
        return {n.node_id: n for n in self.nodes if n.mode == NodeMode.POLLING}

    @cached_property
    def polling_groups(self) -> Dict[int, List[NodeConfig]]:
        groups: Dict[int, List[NodeConfig]] = {}
        for node in self.nodes:
            if node.mode == NodeMode.POLLING:
                groups.setdefault(node.polling_interval_ms, []).append(node)
        return groups

    @cached_property
    def opcua_servers(self) -> Dict[str, OpcuaServerConfig]:
        """server_id → OpcuaServerConfig."""
        return {s.server_id: s for s in self.opcua.servers}

    @cached_property
    def nodes_by_server(self) -> Dict[str, List[NodeConfig]]:
        """server_id → [NodeConfig, ...] — groups nodes by their assigned OPC-UA server."""
        groups: Dict[str, List[NodeConfig]] = {}
        for node in self.nodes:
            groups.setdefault(node.server_id, []).append(node)
        return groups

    # ------------------------------------------------------------------
    # Factory
    # ------------------------------------------------------------------

    @classmethod
    def from_files(cls, config_path: str, nodes_path: str) -> "AppConfig":
        """Load configuration from JSON files."""
        cfg = load_json_file(config_path)
        nodes_data = load_json_file(nodes_path)
        cls._validate(cfg, nodes_data)

        # --- Reconnect resolution ----------------------------------------
        # Priority for each section's reconnect trio:
        #   1. <section>.reconnect.{initial_delay|max_delay|backoff_multiplier}
        #   2. defaults.reconnect.<same>
        #   3. per-protocol fallback (passed via `fallback` arg)
        reconnect_defaults = cfg.get("defaults", {}).get("reconnect", {})

        def _reconnect(section_cfg: Dict, fallback: Dict[str, float]) -> Dict[str, float]:
            sec = section_cfg.get("reconnect", {})
            return {
                "initial_delay":      sec.get("initial_delay",      reconnect_defaults.get("initial_delay",      fallback["initial_delay"])),
                "max_delay":          sec.get("max_delay",          reconnect_defaults.get("max_delay",          fallback["max_delay"])),
                "backoff_multiplier": sec.get("backoff_multiplier", reconnect_defaults.get("backoff_multiplier", fallback["backoff_multiplier"])),
            }

        # Most protocols share these; MQTT historically uses slower, more aggressive back-off.
        _STD_RECON = {"initial_delay": 5.0, "max_delay": 60.0,  "backoff_multiplier": 1.5}
        _MQTT_RECON = {"initial_delay": 5.0, "max_delay": 120.0, "backoff_multiplier": 2.0}
        # ------------------------------------------------------------------

        # --- Siemens / snap7 (optional) -----------------------------------
        s7_cfg = cfg.get("siemens", {})
        s7_recon = _reconnect(s7_cfg, _STD_RECON)
        siemens = SiemensConfig(
            enabled=s7_cfg.get("enabled", False),
            host=s7_cfg.get("host", "192.168.0.1"),
            rack=s7_cfg.get("rack", 0),
            slot=s7_cfg.get("slot", 1),
            port=s7_cfg.get("port", 102),
            connect_timeout_sec=s7_cfg.get("connect_timeout_sec", 5.0),
            initial_reconnect_delay=s7_recon["initial_delay"],
            max_reconnect_delay=s7_recon["max_delay"],
            reconnect_backoff_multiplier=s7_recon["backoff_multiplier"],
            log_values_to_console=s7_cfg.get("log_values_to_console", False),
            nodes_file=s7_cfg.get("nodes_file", "siemens_nodes.json"),
        )

        siemens_nodes: List[SiemensNodeConfig] = []
        if siemens.enabled:
            try:
                s7_nodes_data = load_json_file(siemens.nodes_file)
                defaults = s7_nodes_data.get("defaults", {})
                siemens_nodes = [
                    cls._parse_siemens_node(n, defaults)
                    for n in s7_nodes_data.get("nodes", [])
                ]
            except FileNotFoundError:
                raise ValueError(
                    f"Siemens nodes file not found: '{siemens.nodes_file}'. "
                    "Create it or set siemens.enabled = false."
                )
        # ------------------------------------------------------------------

        # --- Modbus TCP (optional) ----------------------------------------
        mb_cfg = cfg.get("modbus", {})
        mb_recon = _reconnect(mb_cfg, _STD_RECON)
        modbus = ModbusConfig(
            enabled=mb_cfg.get("enabled", False),
            host=mb_cfg.get("host", "192.168.0.10"),
            port=mb_cfg.get("port", 502),
            slave_id=mb_cfg.get("slave_id", 1),
            tags_file=mb_cfg.get("tags_file", "modbus_tags.json"),
            byte_order=mb_cfg.get("byte_order", "big"),
            initial_reconnect_delay=mb_recon["initial_delay"],
            max_reconnect_delay=mb_recon["max_delay"],
            reconnect_backoff_multiplier=mb_recon["backoff_multiplier"],
            log_values_to_console=mb_cfg.get("log_values_to_console", False),
        )
        # ------------------------------------------------------------------

        # --- OPC-UA: build list of OpcuaServerConfig (1 or more servers) ---
        opcua_raw = cfg.get("opcua", {})
        if "servers" in opcua_raw:
            # New multi-server format: {"servers": {"name": {...}, ...}}
            servers = [
                cls._parse_opcua_server(sid, s_cfg, _reconnect(s_cfg, _STD_RECON))
                for sid, s_cfg in opcua_raw["servers"].items()
            ]
        else:
            # Old single-server format — wrap transparently as server_id="default"
            servers = [cls._parse_opcua_server("default", opcua_raw, _reconnect(opcua_raw, _STD_RECON))]
        opcua = OPCUAConfig(servers=servers)
        # ------------------------------------------------------------------

        # --- MQTT (optional) ----------------------------------------------
        mq_cfg = cfg.get("mqtt", {})
        mq_tls = mq_cfg.get("tls", {})
        mq_recon = _reconnect(mq_cfg, _MQTT_RECON)
        mqtt = MQTTConfig(
            enabled                      = mq_cfg.get("enabled",                      False),
            host                         = mq_cfg.get("host",                         "localhost"),
            port                         = mq_cfg.get("port",                         1883),
            client_id                    = mq_cfg.get("client_id",                    ""),
            keepalive_seconds            = mq_cfg.get("keepalive_seconds",            60),
            timeout_seconds              = mq_cfg.get("timeout_seconds",              10.0),
            qos                          = mq_cfg.get("qos",                          1),
            protocol_version             = mq_cfg.get("protocol_version",             "3.1.1"),
            tags_file                    = mq_cfg.get("tags_file",                    "mqtt_tags.json"),
            username                     = mq_cfg.get("username",                     ""),
            password                     = mq_cfg.get("password",                     ""),
            tls_enabled                  = mq_tls.get("enabled",                      False),
            ca_cert                      = mq_tls.get("ca_cert",                      ""),
            client_cert                  = mq_tls.get("client_cert",                  ""),
            client_key                   = mq_tls.get("client_key",                   ""),
            initial_reconnect_delay      = mq_recon["initial_delay"],
            max_reconnect_delay          = mq_recon["max_delay"],
            reconnect_backoff_multiplier = mq_recon["backoff_multiplier"],
            log_values_to_console        = mq_cfg.get("log_values_to_console",        False),
        )
        # ------------------------------------------------------------------

        # --- MQTT publisher / sink (optional) -----------------------------
        mp_cfg = cfg.get("mqtt_publisher", {})
        mp_tls = mp_cfg.get("tls", {})
        mp_recon = _reconnect(mp_cfg, _MQTT_RECON)
        mqtt_publisher = MQTTPublisherConfig(
            enabled                      = mp_cfg.get("enabled",            False),
            host                         = mp_cfg.get("host",               "localhost"),
            port                         = mp_cfg.get("port",               1883),
            client_id                    = mp_cfg.get("client_id",          ""),
            keepalive_seconds            = mp_cfg.get("keepalive_seconds",  60),
            timeout_seconds              = mp_cfg.get("timeout_seconds",    10.0),
            qos                          = mp_cfg.get("qos",                0),
            retain                       = mp_cfg.get("retain",             False),
            protocol_version             = mp_cfg.get("protocol_version",   "3.1.1"),
            topic_template               = mp_cfg.get("topic_template",     "plc/{source}/{name}"),
            payload_format               = mp_cfg.get("payload_format",     "json"),
            include_timestamp            = mp_cfg.get("include_timestamp",  True),
            include_quality              = mp_cfg.get("include_quality",    True),
            username                     = mp_cfg.get("username",           ""),
            password                     = mp_cfg.get("password",           ""),
            tls_enabled                  = mp_tls.get("enabled",            False),
            ca_cert                      = mp_tls.get("ca_cert",            ""),
            client_cert                  = mp_tls.get("client_cert",        ""),
            client_key                   = mp_tls.get("client_key",         ""),
            batch_size                   = mp_cfg.get("batch_size",         100),
            flush_interval_sec           = mp_cfg.get("flush_interval_sec", 1.0),
            max_queue_size               = mp_cfg.get("max_queue_size",     5000),
            initial_reconnect_delay      = mp_recon["initial_delay"],
            max_reconnect_delay          = mp_recon["max_delay"],
            reconnect_backoff_multiplier = mp_recon["backoff_multiplier"],
        )
        # ------------------------------------------------------------------

        return cls(
            opcua=opcua,
            database=DatabaseConfig(
                enabled=cfg.get("database", {}).get("enabled", False),
                file=cfg.get("database", {}).get("file", "data/opcua.db"),
                table_prefix=cfg.get("database", {}).get("table_prefix", "opcua_values"),
                daily_tables=cfg.get("database", {}).get("daily_tables", True),
                retention_days=cfg.get("database", {}).get("retention_days", 7),
                cleanup_time=cfg.get("database", {}).get("cleanup_time", "02:00"),
                batch_size=cfg.get("database", {}).get("batch_size", 500),
                flush_interval_sec=cfg.get("database", {}).get("flush_interval_sec", 10.0),
                store_all_changes=cfg.get("database", {}).get("store_all_changes", True),
            ),
            csv=CSVConfig(
                enabled=cfg.get("csv", {}).get("enabled", False),
                file=cfg.get("csv", {}).get("file", "data/opcua.csv"),
                flush_interval_sec=cfg.get("csv", {}).get("flush_interval_sec", 2.0),
            ),
            influxdb=InfluxDBConfig(
                enabled=cfg.get("influxdb", {}).get("enabled", False),
                url=cfg.get("influxdb", {}).get("url", "http://localhost:8086"),
                token=cfg.get("influxdb", {}).get("token", ""),
                org=cfg.get("influxdb", {}).get("org", "my-org"),
                bucket=cfg.get("influxdb", {}).get("bucket", "opcua"),
                measurement=cfg.get("influxdb", {}).get("measurement", "opcua_values"),
                batch_size=cfg.get("influxdb", {}).get("batch_size", 500),
                flush_interval_sec=cfg.get("influxdb", {}).get("flush_interval_sec", 10.0),
                max_queue_size=cfg.get("influxdb", {}).get("max_queue_size", 10000),
                timeout_ms=cfg.get("influxdb", {}).get("timeout_ms", 10000),
                use_ingest_timestamp=cfg.get("influxdb", {}).get("use_ingest_timestamp", False),
                quality_as_field=cfg.get("influxdb", {}).get("quality_as_field", False),
            ),
            thrift=ThriftConfig(
                enabled=cfg.get("thrift", {}).get("enabled", False),
                host=cfg.get("thrift", {}).get("connection", {}).get("host", "localhost"),
                port=cfg.get("thrift", {}).get("connection", {}).get("port", 9089),
                transport=cfg.get("thrift", {}).get("connection", {}).get("transport", "tls"),
                named_pipe=cfg.get("thrift", {}).get("connection", {}).get(
                    "named_pipe", r"axeda\agent\ThriftServer"),
                unix_socket_path=cfg.get("thrift", {}).get("connection", {}).get(
                    "unix_socket_path", "/tmp/ThriftServer"),
                notify_socket_path=cfg.get("thrift", {}).get("connection", {}).get(
                    "notify_socket_path", "/tmp/ThriftNotification"),
                timeout_seconds=cfg.get("thrift", {}).get("connection", {}).get("timeout_seconds", 10),
                tls_enabled=cfg.get("thrift", {}).get("tls", {}).get("enabled", False),
                ca_cert=cfg.get("thrift", {}).get("tls", {}).get("ca_cert", ""),
                client_cert=cfg.get("thrift", {}).get("tls", {}).get("client_cert", ""),
                client_key=cfg.get("thrift", {}).get("tls", {}).get("client_key", ""),
                username=cfg.get("thrift", {}).get("auth", {}).get("username", ""),
                password=cfg.get("thrift", {}).get("auth", {}).get("password", ""),
                device_model=cfg.get("thrift", {}).get("device", {}).get("model", ""),
                device_serial=cfg.get("thrift", {}).get("device", {}).get("serial", ""),
                batch_size=cfg.get("thrift", {}).get("batch_size", 50),
                flush_interval_sec=cfg.get("thrift", {}).get("flush_interval_sec", 5.0),
                max_queue_size=cfg.get("thrift", {}).get("max_queue_size", 5000),
                reconnect_interval_sec=cfg.get("thrift", {}).get("reconnect_interval_sec", 15.0),
                health_check_interval_sec=cfg.get("thrift", {}).get("health_check_interval_sec", 30.0),
            ),
            health=HealthConfig(
                timeout_sec=cfg["health"]["timeout_sec"],
                heartbeat_interval_sec=cfg.get("health", {}).get("heartbeat_interval_sec", 60),
                json_export_enabled=cfg.get("health", {}).get("json_export_enabled", False),
                json_export_dir=cfg.get("health", {}).get("json_export_dir", "data/health"),
                json_export_interval_sec=cfg.get("health", {}).get("json_export_interval_sec", 10),
                systemd_watchdog_mode=str(
                    cfg.get("health", {}).get("systemd_watchdog_mode", "auto")
                ).lower(),
                systemd_watchdog_interval_sec=float(
                    cfg.get("health", {}).get("systemd_watchdog_interval_sec", 0.0)
                ),
            ),
            logging=LoggingConfig(
                file=cfg["logging"]["file"],
                backup_count=cfg["logging"].get("backup_count", 30),
                default_level=cfg["logging"].get("default_level", "INFO"),
                daily_levels=cfg["logging"].get("daily_levels", {}),
            ),
            rest=RESTConfig(
                host=cfg.get("rest", {}).get("host", "0.0.0.0"),
                port=cfg.get("rest", {}).get("port", 8081),
                html_enabled=cfg.get("rest", {}).get("html_enabled", False),
                html_refresh_sec=cfg.get("rest", {}).get("html_refresh_sec", 5),
            ),
            nodes=cls._load_all_nodes(nodes_data, servers),
            siemens=siemens,
            siemens_nodes=siemens_nodes,
            modbus=modbus,
            mqtt=mqtt,
            mqtt_publisher=mqtt_publisher,
        )

    @staticmethod
    def _validate(cfg: Dict, nodes_data: Dict) -> None:
        """Validate configuration."""
        # OPC-UA section must have either old server_url or new servers dict
        opcua = cfg.get("opcua", {})
        if not opcua:
            raise ValueError("Missing config section: opcua")
        if "server_url" not in opcua and "servers" not in opcua:
            raise ValueError(
                "Missing config: opcua.server_url (single-server) or opcua.servers (multi-server)"
            )

        # health and logging are always required
        for section, keys in (("health", ["timeout_sec"]), ("logging", ["file"])):
            if section not in cfg:
                raise ValueError(f"Missing config section: {section}")
            for k in keys:
                if k not in cfg[section]:
                    raise ValueError(f"Missing config: {section}.{k}")

        csv_on = cfg.get("csv", {}).get("enabled", False)
        db_on = cfg.get("database", {}).get("enabled", False)
        influx_on = cfg.get("influxdb", {}).get("enabled", False)
        thrift_on = cfg.get("thrift", {}).get("enabled", False)
        mqtt_pub_on = cfg.get("mqtt_publisher", {}).get("enabled", False)
        if not (csv_on or db_on or influx_on or thrift_on or mqtt_pub_on):
            raise ValueError(
                "Enable at least one storage (CSV, database, influxdb, thrift, or mqtt_publisher)"
            )

        # Duplicate name check — scoped per server_id so the same name on two
        # different servers is legal (they'll be qualified when written).
        from collections import defaultdict
        global_defaults = nodes_data.get("defaults", {})
        default_sid = global_defaults.get("server_id", "default")
        server_names: Dict[str, List[str]] = defaultdict(list)
        for n in nodes_data.get("nodes", []):
            sid = n.get("server_id", default_sid)
            server_names[sid].append(n["name"])
        for sid, names in server_names.items():
            if len(names) != len(set(names)):
                dups = {nm for nm in names if names.count(nm) > 1}
                raise ValueError(f"Duplicate node names in server '{sid}': {dups}")

    @staticmethod
    def _parse_node_config(node: Dict, defaults: Dict, server_id: str = "default") -> NodeConfig:
        """Parse a single node configuration with defaults."""
        default_deadband = defaults.get("deadband", {})
        default_aggregation = defaults.get("aggregation", {})

        db_cfg = node.get("deadband", default_deadband)
        deadband = DeadbandConfig(
            type=DeadbandType(db_cfg.get("type", "none")),
            value=float(db_cfg.get("value", 0.0)),
        )

        agg_cfg = node.get("aggregation", default_aggregation)
        agg_type = agg_cfg.get("type", "none")
        if agg_type == "none":
            aggregation = AggregationConfig()
        else:
            aggregation = AggregationConfig(
                type=AggregationType(agg_type),
                interval=AggregationInterval(agg_cfg.get("interval", "hour")),
                custom_seconds=int(agg_cfg.get("custom_seconds", 60)),
                align_to_interval=bool(agg_cfg.get("align_to_interval", True)),
            )

        # --- Complex structure expansion fields ---
        array_mode = str(node.get("array_mode", defaults.get("array_mode", "scalar")))
        if array_mode not in ("scalar", "flatten", "json", "first"):
            raise ValueError(
                f"Node '{node['name']}': array_mode must be scalar|flatten|json|first, "
                f"got '{array_mode}'"
            )

        array_names = tuple(
            str(n) for n in node.get("array_names", defaults.get("array_names", []))
        )
        struct_fields = tuple(
            str(f) for f in node.get("struct_fields", defaults.get("struct_fields", []))
        )
        raw_enum = node.get("enum_map", defaults.get("enum_map", {}))
        # Convert {"0": "Stopped", "1": "Running"} → (("0","Stopped"),("1","Running"))
        enum_map = tuple(sorted(raw_enum.items()))

        browse_children = bool(node.get("browse_children", defaults.get("browse_children", False)))
        browse_depth    = int( node.get("browse_depth",    defaults.get("browse_depth",    1)))
        browse_filter   = str( node.get("browse_filter",   defaults.get("browse_filter",   "variables")))
        if browse_filter not in ("variables", "all"):
            raise ValueError(
                f"Node '{node['name']}': browse_filter must be variables|all, "
                f"got '{browse_filter}'"
            )

        return NodeConfig(
            node_id=node["node_id"],
            name=node["name"],
            mode=NodeMode(node.get("mode", defaults.get("mode", "subscription"))),
            polling_interval_ms=node.get(
                "polling_interval_ms", defaults.get("polling_interval_ms", 500)
            ),
            deadband=deadband,
            aggregation=aggregation,
            influxdb_polling_interval_ms=int(
                node.get("influxdb_polling_interval_ms",
                         defaults.get("influxdb_polling_interval_ms", 0))
            ),
            mqtt_polling_interval_ms=int(
                node.get("mqtt_polling_interval_ms",
                         defaults.get("mqtt_polling_interval_ms", 0))
            ),
            server_id=server_id,
            array_mode=array_mode,
            array_names=array_names,
            struct_fields=struct_fields,
            enum_map=enum_map,
            browse_children=browse_children,
            browse_depth=browse_depth,
            browse_filter=browse_filter,
        )

    @staticmethod
    def _parse_opcua_server(sid: str, server_cfg: Dict, reconnect: Dict) -> OpcuaServerConfig:
        """Build an OpcuaServerConfig from a JSON dict and resolved reconnect timings."""
        return OpcuaServerConfig(
            server_id=sid,
            server_url=server_cfg["server_url"],
            subscription_ms=server_cfg.get("subscription_ms", 500),
            session_timeout_ms=server_cfg.get("session_timeout_ms", 3600000),
            secure_channel_timeout_ms=server_cfg.get("secure_channel_timeout_ms", 3600000),
            request_timeout_ms=server_cfg.get("request_timeout_ms", 10000),
            keepalive_interval_sec=server_cfg.get("keepalive_interval_sec", 30),
            log_values_to_console=server_cfg.get("log_values_to_console", False),
            security=server_cfg.get("security", {}),
            polling_read_timeout_sec=server_cfg.get("polling_read_timeout_sec", 5.0),
            polling_stats_interval_sec=server_cfg.get("polling_stats_interval_sec", 60),
            polling_startup_delay_sec=server_cfg.get("polling_startup_delay_sec", 2.0),
            initial_reconnect_delay=reconnect["initial_delay"],
            max_reconnect_delay=reconnect["max_delay"],
            reconnect_backoff_multiplier=reconnect["backoff_multiplier"],
            nodes_file=server_cfg.get("nodes_file", ""),
        )

    @staticmethod
    def _load_all_nodes(
        global_nodes_data: Dict,
        servers: List[OpcuaServerConfig],
    ) -> List[NodeConfig]:
        """Load nodes from the global file and optional per-server files.

        Assignment priority (highest first):
          1. Explicit ``server_id`` on a node JSON entry.
          2. ``server_id`` in the file's ``defaults`` block.
          3. ``"default"`` (backward-compatible single-server behaviour).

        Nodes in a per-server file (``OpcuaServerConfig.nodes_file``) default
        to that server's ``server_id`` unless an explicit per-node override is
        present.
        """
        all_nodes: List[NodeConfig] = []
        global_defaults = global_nodes_data.get("defaults", {})
        default_server_id = global_defaults.get("server_id", "default")

        for n in global_nodes_data.get("nodes", []):
            sid = n.get("server_id", default_server_id)
            all_nodes.append(AppConfig._parse_node_config(n, global_defaults, sid))

        # Per-server node files
        for srv in servers:
            if not srv.nodes_file:
                continue
            srv_data = load_json_file(srv.nodes_file)
            srv_defaults = srv_data.get("defaults", {})
            for n in srv_data.get("nodes", []):
                sid = n.get("server_id", srv.server_id)
                all_nodes.append(AppConfig._parse_node_config(n, srv_defaults, sid))

        return all_nodes

    @staticmethod
    def _parse_siemens_node(node: Dict, defaults: Dict) -> "SiemensNodeConfig":
        """Parse a single Siemens tag configuration with defaults applied."""
        default_deadband = defaults.get("deadband", {})
        default_aggregation = defaults.get("aggregation", {})

        db_cfg = node.get("deadband", default_deadband)
        deadband = DeadbandConfig(
            type=DeadbandType(db_cfg.get("type", "none")),
            value=float(db_cfg.get("value", 0.0)),
        )

        agg_cfg = node.get("aggregation", default_aggregation)
        agg_type = agg_cfg.get("type", "none")
        if agg_type == "none":
            aggregation = AggregationConfig()
        else:
            aggregation = AggregationConfig(
                type=AggregationType(agg_type),
                interval=AggregationInterval(agg_cfg.get("interval", "hour")),
                custom_seconds=int(agg_cfg.get("custom_seconds", 60)),
                align_to_interval=bool(agg_cfg.get("align_to_interval", True)),
            )

        return SiemensNodeConfig(
            name=node["name"],
            area=SiemensArea(node.get("area", defaults.get("area", "DB"))),
            db_number=int(node.get("db_number", defaults.get("db_number", 1))),
            byte_offset=int(node["byte_offset"]),
            data_type=SiemensDataType(node.get("data_type", defaults.get("data_type", "REAL"))),
            bit_offset=int(node.get("bit_offset", 0)),
            polling_interval_ms=int(
                node.get("polling_interval_ms", defaults.get("polling_interval_ms", 1000))
            ),
            deadband=deadband,
            aggregation=aggregation,
        )

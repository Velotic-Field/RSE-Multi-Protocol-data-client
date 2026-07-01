# `config.json` — Application configuration reference

Companion documentation for [`config.json`](config.json). Defines all
broker / server / sink connection parameters, security, and operational
tuning. Loaded by [`config/loader.py`](config/loader.py) into the
`AppConfig` dataclass tree at startup. Edits require a restart.

The OPC-UA **node list** lives in a separate file
([`opc_nodes.json`](opc_nodes.json)) — see [OPC_NODES_README.md](OPC_NODES_README.md).

---

## Top-level structure

```jsonc
{
  "_reconnect_documentation": { ... },   // OPTIONAL inline help; ignored
  "defaults":       { ... },             // shared defaults (currently: reconnect)
  "opcua":          { ... },             // OPC-UA server connection
  "siemens":        { ... },             // Siemens S7 source (optional)
  "modbus":         { ... },             // Modbus TCP source (optional)
  "mqtt":           { ... },             // MQTT subscriber source (optional)
  "database":       { ... },             // SQLite sink (optional)
  "csv":            { ... },             // CSV file sink (optional)
  "influxdb":       { ... },             // InfluxDB 2.x sink (optional)
  "mqtt_publisher": { ... },             // MQTT publisher sink (optional)
  "thrift":         { ... },             // Axeda / ThingWorx Thrift sink (optional)
  "health":         { ... },             // Heartbeat + JSON export
  "logging":        { ... },             // Log file + level
  "rest":           { ... }              // /status REST API
}
```

Anything starting with `_` is treated as a comment and ignored. At least
**one** sink must be enabled (CSV, database, influxdb, thrift, or
mqtt_publisher) or startup fails with `Enable at least one storage`.

OPC-UA is **always on** — there is no `opcua.enabled` flag because it is the
project's primary source.

---

## `defaults.reconnect` — shared reconnect schema

All TCP-based protocol clients (OPC-UA, Siemens S7, Modbus, MQTT subscriber,
MQTT publisher) use the same exponential back-off pattern. You can set
fleet-wide defaults here and override per protocol.

```jsonc
"defaults": {
  "reconnect": {
    "initial_delay":      5.0,    // first retry wait (seconds)
    "max_delay":          60.0,   // ceiling for the back-off
    "backoff_multiplier": 1.5     // delay *= multiplier on each failure
  }
}
```

Resolution order (highest priority first):

1. `<section>.reconnect.<field>` — per-protocol override
2. `defaults.reconnect.<field>` — this block
3. Hard-coded protocol fallback in [`config/loader.py`](config/loader.py)

The MQTT subscriber's hard-coded fallback is `5 / 120 / 2.0` (slower, because
broker churn warrants longer waits). The Thrift writer uses a different
schema (`reconnect_interval_sec` only) and is **not** affected by this block.

---

## `opcua` — OPC-UA data source

Two configuration formats are supported: **single-server** (backward compatible)
and **multi-server**. All other configuration is identical between the two.

---

### Single-server format (backward compatible)

Place connection parameters directly inside the `"opcua"` block. The loader
assigns this server the `server_id = "default"` internally. Existing
configurations are unchanged.

```jsonc
"opcua": {
  "server_url":                "opc.tcp://host:49320",
  "subscription_ms":           500,
  "session_timeout_ms":        3600000,
  "secure_channel_timeout_ms": 3600000,
  "request_timeout_ms":        10000,
  "keepalive_interval_sec":    30,
  "log_values_to_console":     false,
  "polling_startup_delay_sec": 2.0,
  "polling_read_timeout_sec":  5.0,
  "polling_stats_interval_sec": 60,
  "security": { "mode": "none" }
}
```

---

### Multi-server format

Use an `"opcua.servers"` object. Each **key** becomes the `server_id`; each
**value** has the same per-server connection fields as the single-server format.
The application starts one independent asyncio task per server with its own
reconnect loop.

```jsonc
"opcua": {
  "servers": {
    "main": {
      "server_url":  "opc.tcp://192.168.0.10:49320",
      "subscription_ms": 500,
      "security": { "mode": "username", "username": "op", "password": "secret" }
    },
    "line2": {
      "server_url":  "opc.tcp://192.168.0.20:49320",
      "subscription_ms": 500,
      "nodes_file":  "opc_nodes_line2.json",
      "security": { "mode": "none" }
    }
  }
}
```

**`server_id` rules:**

| Server ID | Tag name behaviour |
|---|---|
| `"default"` | Tag names stored as-is (e.g. `poll:Temperature`) — fully backward compatible. |
| anything else | Tag names prefixed with the server ID (e.g. `poll:line2.Temperature`). |

**Node assignment** — three ways to route nodes to a server:

1. **Per-server `nodes_file`** — put a `"nodes_file": "opc_nodes_line2.json"` key
   in the server's block. All nodes in that file default to that server's
   `server_id`.
2. **Global file `server_id` field** — add `"server_id": "line2"` to individual
   node entries in the global `opc_nodes.json`.
3. **Global file `defaults.server_id`** — set it in the `defaults` block to
   assign all nodes in the file to one server by default.

---

### Per-server connection fields

These fields apply identically whether the server is defined as the single-server
top level or as an entry inside `servers`.

| Field | Default | Meaning |
|---|---|---|
| `server_url` | — (required) | `opc.tcp://host:port` of the OPC-UA server (Kepware, Siemens, Prosys, etc.). |
| `subscription_ms` | `500` | Notification publish interval the client requests for monitored items. |
| `session_timeout_ms` | `3600000` | How long the server holds the session open without keepalives. |
| `secure_channel_timeout_ms` | `3600000` | Lifetime of the secure channel before it is renegotiated. |
| `request_timeout_ms` | `10000` | Per-request timeout for read/write/browse operations. |
| `keepalive_interval_sec` | `30` | How often the client pings the server. |
| `log_values_to_console` | `false` | When `true`, sets the console logger to `INFO` so per-update lines appear. File log is unaffected. |
| `polling_startup_delay_sec` | `2.0` | Wait this long after connect before starting polling tasks (lets the server warm caches). |
| `polling_read_timeout_sec` | `5.0` | Per-cycle read deadline. Cycles that exceed this are logged. |
| `polling_stats_interval_sec` | `60` | How often per-group polling stats are logged. |
| `nodes_file` | `""` | (Multi-server only) Path to an extra per-server node list file. Nodes in this file default to this server's `server_id`. Leave blank to use only the global `opc_nodes.json`. |
| `security` | see below | Auth + encryption settings. |

### `opcua.security`

The active mode is selected by the `mode` field. Several reference snippets
sit alongside the active block in `_security_documentation` for copy/paste.

| `mode` | Auth | Encryption | Required fields |
|---|---|---|---|
| `"none"` | none | none | — |
| `"username"` | username/password (plaintext on the wire) | none | `username`, `password` |
| `"cert"` | client certificate | per `policy` + `security_mode` | `policy`, `security_mode`, `client_cert`, `client_key` |
| `"username_cert"` | username/password **inside** an encrypted channel | per `policy` + `security_mode` | all of the above |

Supported `policy` values: `Basic256Sha256` (recommended), `Basic128Rsa15`
(deprecated), `Basic256` (deprecated), `Aes128_Sha256_RsaOaep`,
`Aes256_Sha256_RsaPss` (strongest).

`security_mode`: `"Sign"` or `"SignAndEncrypt"`.

#### Cert file format (do not change extensions)

| File | Format | Purpose |
|---|---|---|
| `client.der` | DER binary | Client certificate (`client_cert`) |
| `client.pem` | PEM text | Private key (`client_key`) |

Generate with `python3 generate_opcua_certs.py --app-uri urn:MyGateway:client --out-dir ./certs`.
For Kepware, import `client.der` into **Trusted Clients** via the OPC UA
Configuration Manager and restart the Kepware service.

---

## Sources (other than OPC-UA)

All three are disabled by default. Each pulls tags from its own JSON tag file.

### `siemens` — Siemens S7 via snap7

```jsonc
"siemens": {
  "enabled":             false,
  "host":                "192.168.0.5",
  "rack":                0,
  "slot":                1,                     // 1 for S7-300/400, 0 for S7-1200/1500
  "port":                102,
  "connect_timeout_sec": 5.0,
  "log_values_to_console": false,
  "nodes_file":          "siemens_nodes.json"
}
```

PLC TIA Portal requirements: DBs must have **Optimized block access disabled**;
the CPU must allow **PUT/GET communication**.

### `modbus` — Modbus TCP via pymodbus

```jsonc
"modbus": {
  "enabled":   false,
  "host":      "192.168.0.10",
  "port":      502,
  "slave_id":  1,
  "tags_file": "modbus_tags.json",
  "byte_order": "big",                          // "big" (standard) or "little" (non-standard devices)
  "log_values_to_console": false
}
```

### `mqtt` — MQTT subscriber via aiomqtt

```jsonc
"mqtt": {
  "enabled":           false,
  "host":              "broker.local",
  "port":              1883,                    // 8883 for TLS
  "client_id":         "",                      // empty = auto-generate
  "keepalive_seconds": 60,
  "qos":               1,
  "protocol_version":  "3.1.1",                 // "3.1" | "3.1.1" | "5.0"
  "tags_file":         "mqtt_tags.json",
  "username":          "",
  "password":          "",
  "tls_enabled":       false,
  "ca_cert":           "",
  "client_cert":       "",
  "client_key":        ""
}
```

> **Important on Windows:** aiomqtt + paho-mqtt require asyncio's
> **SelectorEventLoop**. The default ProactorEventLoop raises
> `NotImplementedError` on `add_reader`. The fix is already in
> [`main.py`](main.py) (`asyncio.set_event_loop_policy(WindowsSelectorEventLoopPolicy())`)
> but worth knowing if you stand up alternative entry points.

---

## Sinks

Each one writes the collected values to a different destination. Enable
whichever combination fits your deployment.

### `database` — SQLite

```jsonc
"database": {
  "enabled":           false,
  "file":              "data/opcua.db",
  "table_prefix":      "opcua_values",
  "daily_tables":      true,
  "retention_days":    7,
  "cleanup_time":      "02:00",
  "batch_size":        500,
  "flush_interval_sec": 10.0,
  "store_all_changes": true
}
```

| Field | Notes |
|---|---|
| `daily_tables` | When `true`, one table per day named `<table_prefix>_YYYY_MM_DD`. Old tables are dropped by the cleanup task. |
| `retention_days` | Daily tables older than this are deleted at `cleanup_time` (HH:MM). Only used when `daily_tables = true`. |
| `cleanup_time` | Local-time HH:MM when the daily cleanup task runs. |
| `batch_size` | Rows per `executemany`. Larger = fewer commits, more RAM. |
| `flush_interval_sec` | Maximum time a row sits in the queue before being committed. |
| `store_all_changes` | `true` = INSERT every value. `false` = upsert: keep only the latest value per tag in `<prefix>_latest`. |

The writer enables `PRAGMA journal_mode=WAL` and `synchronous=NORMAL` for
throughput; values are tunable via the dataclass but rarely overridden in
JSON.

### `csv` — Rolling CSV file

```jsonc
"csv": {
  "enabled":           true,
  "file":              "data/opcua.csv",
  "flush_interval_sec": 2.0
}
```

One row per (tag, timestamp). Header is written on file create. The writer
keeps an open file handle and flushes on `flush_interval_sec`.

### `influxdb` — InfluxDB 2.x

```jsonc
"influxdb": {
  "enabled":            true,
  "url":                "http://localhost:8086",
  "token":              "<API token>",
  "org":                "PTC",
  "bucket":             "RSEClient",
  "measurement":        "SNPTC12346",
  "batch_size":         1000,
  "flush_interval_sec": 1.0,
  "max_queue_size":     10000,
  "timeout_ms":         10000,

  "use_ingest_timestamp": false,

  "sampling_enabled":    true,
  "sampling_strategy":   "time",
  "sampling_interval_sec": 1.0,
  "sampling_count":      1
}
```

| Field | Notes |
|---|---|
| `token` | Influx API token with **write** permission on the bucket. Treat as a secret — do not commit real production tokens. |
| `bucket` | Target bucket; created via `influx bucket create` if missing. |
| `measurement` | Becomes the `_measurement` field of every point. Tag name goes to the `tag` field (the influx tag, not the OPC-UA tag). |
| `batch_size` / `flush_interval_sec` | Trade off latency vs. write efficiency. The writer flushes on whichever limit is hit first. |
| `use_ingest_timestamp` | `true` = stamp every point with the gateway's UTC time at enqueue. **Recommended for Kepware/OPC** because tags whose value does not change keep the same SourceTimestamp and would otherwise upsert the same Influx point. `false` = keep the PLC SourceTimestamp (default). |
| `sampling_enabled` | When `true`, applies a client-side rate limit on top of any per-node `influxdb_polling_interval_ms`. `time` strategy = at most one sample per `sampling_interval_sec`; `count` strategy = every Nth sample. |

### `mqtt_publisher` — MQTT broker sink

```jsonc
"mqtt_publisher": {
  "enabled":           true,
  "host":              "localhost",
  "port":              1884,
  "client_id":         "RSE",
  "keepalive_seconds": 60,
  "timeout_seconds":   10.0,
  "qos":               0,
  "retain":            false,
  "protocol_version":  "3.1.1",

  "topic_template":    "plc/{source}/{name}",
  "payload_format":    "json",                  // "json" | "raw"
  "include_timestamp": true,
  "include_quality":   true,

  "username":          "",
  "password":          "",
  "tls": {
    "enabled":     false,
    "ca_cert":     "",
    "client_cert": "",
    "client_key":  ""
  },

  "batch_size":         100,
  "flush_interval_sec": 1.0,
  "max_queue_size":     5000
}
```

#### Topic template variables

| Variable | Substituted with |
|---|---|
| `{source}` | `sub` \| `poll` \| `agg` \| `s7` \| `mb` \| `mqtt` |
| `{name}` | bare tag name |
| `{tag_key}` | full prefixed key, e.g. `s7:Tank_Level` |

If the same broker is used by both the `mqtt` source section and this
publisher, **keep the topic spaces disjoint** (e.g. subscribe under
`plant/in/#`, publish under `plant/out/...`) or you create a feedback loop.

#### Payload format

| Format | Body |
|---|---|
| `"json"` | `{"name", "value", "source", "timestamp"?, "quality"?}` (timestamp / quality are gated by their `include_*` flags) |
| `"raw"` | stringified value only, e.g. `b"23.4"` |

#### Per-node publish rate

The MQTT publisher honours the per-node `mqtt_polling_interval_ms` field in
[`opc_nodes.json`](opc_nodes.json) — see
[OPC_NODES_README.md](OPC_NODES_README.md#sink-specific-intervals) for the
matrix.

#### Dependency

Requires `aiomqtt` (`pip install aiomqtt`). If the package is missing, the
writer logs an `[MQTT-PUB] Disabled due to missing dependency` ERROR at
startup and the heartbeat re-emits a `[CONFIG]` WARNING every 60 s.

### `thrift` — Axeda / ThingWorx Thrift agent

```jsonc
"thrift": {
  "enabled": true,
  "connection": {
    "host":               "localhost",
    "port":               9089,
    "transport":          "tls",                // tcp | tls | pipe | unix
    "named_pipe":         "axeda\\agent\\ThriftServer",   // pipe transport (Windows)
    "unix_socket_path":   "/tmp/ThriftServer",            // unix transport (Linux/macOS)
    "notify_socket_path": "/tmp/ThriftNotification",      // unix transport
    "timeout_seconds":    10
  },
  "tls": {
    "enabled":     false,
    "ca_cert":     "",
    "client_cert": "",
    "client_key":  ""
  },
  "auth": {
    "username": "",
    "password": ""                              // pre-encrypted via Axeda EProtect
  },
  "device": {
    "model":  "CFA-810-38",
    "serial": "SNPTC12346"
  },

  "batch_size":               150,
  "flush_interval_sec":       1.0,
  "max_queue_size":           5000,
  "reconnect_interval_sec":   5.0,
  "health_check_interval_sec": 15.0
}
```

#### Transport choice

| `transport` | Use when |
|---|---|
| `unix` | Local agent on Linux/macOS (POSIX domain socket; fastest) |
| `pipe` | Local agent on Windows (named pipe; fastest on Windows) |
| `tls` | Remote agent or any encrypted channel |
| `tcp` | Local/trusted network only — no encryption |

#### Non-obvious requirements

These are baked into the writer and should not be changed casually:

- **`TBufferedTransport` (unframed)** — the Axeda agent rejects framed transport. `GetDeviceIds()` will hang.
- **TLS 1.2 minimum** — Axeda rejects TLS 1.0/1.1 with `tlsv1 alert protocol version`.
- **Leave `device.model` and `device.serial` blank** to auto-detect via `GetDeviceIds()`. First returned device wins.

#### Tag naming inside Axeda

| Source | Tag key sent to Axeda |
|---|---|
| OPC-UA subscription | `sub.<node-name>` |
| OPC-UA polling | `poll.<node-name>` |
| OPC-UA aggregation | `agg.<node-name>` |
| Siemens S7 | `s7:<node-name>` |
| Modbus TCP | `mb:<node-name>` |

These prefixes must already exist as data items in the Axeda Agent's data
model; unknown items are added to a per-process blacklist and silently
skipped on subsequent writes (search the log for `Thrift tag '...' permanently
skipped`).

#### Reconnect

Note the **different schema** here — `reconnect_interval_sec` is a single
value, not the `defaults.reconnect` schema used by other protocols.

---

## `health` — heartbeat and JSON export

```jsonc
"health": {
  "timeout_sec":              5,
  "heartbeat_interval_sec":   60,
  "json_export_enabled":      true,
  "json_export_dir":          "data/health",
  "json_export_interval_sec": 30
}
```

| Field | Notes |
|---|---|
| `heartbeat_interval_sec` | Cadence of `♥ Heartbeat` log lines (also when `[CONFIG]` reminders for misconfigured writers are re-emitted). |
| `json_export_enabled` | When `true`, periodic JSON snapshots of state + queue sizes are written for external monitoring tools. |
| `json_export_dir` | Where snapshots are written. |
| `json_export_interval_sec` | Snapshot cadence. |

---

## `logging`

```jsonc
"logging": {
  "file":          "logs/opcua.log",
  "backup_count":  3,
  "default_level": "WARNING",
  "daily_levels":  {}
}
```

| Field | Notes |
|---|---|
| `file` | Active log file. Daily rotation with `YYYY-MM-DD` suffix; older files are deleted past `backup_count`. |
| `backup_count` | Number of historical daily logs to keep. |
| `default_level` | Default file-handler log level. Set to `INFO` for verbose diagnostics, `WARNING` for production. |
| `daily_levels` | Map `"HH:MM" → "LEVEL"` to schedule day-time-of-day level switches, e.g. `{"06:00": "DEBUG", "22:00": "WARNING"}`. Empty `{}` keeps `default_level` all day. |

The console handler is gated by `opcua.log_values_to_console` (sets level
INFO/WARNING) and by the `--service` CLI flag (which removes the console
handler entirely). See [main.py](main.py) and
[core/logging_manager.py](core/logging_manager.py).

---

## `rest` — `/status` API

```jsonc
"rest": {
  "host":             "0.0.0.0",
  "port":             8081,
  "html_enabled":     true,
  "html_refresh_sec": 20
}
```

| Field | Notes |
|---|---|
| `host` | Bind address. `0.0.0.0` listens on all interfaces; use `127.0.0.1` for loopback only. |
| `port` | TCP port for the REST + HTML server. |
| `html_enabled` | When `true`, `GET /` returns a self-refreshing HTML dashboard. When `false`, only JSON endpoints are served. |
| `html_refresh_sec` | Auto-refresh interval baked into the HTML page. |

JSON endpoints provided by [`api/rest.py`](api/rest.py):
`/status`, `/metrics`, `/values`. Use these for external monitoring tools
(Prometheus exporters, dashboards, scripts).

---

## Pitfalls and operational notes

1. **At least one sink must be enabled.** The loader rejects configurations
   where every sink is `enabled: false`.
2. **Restart required after edits.** No hot reload — change → stop → start.
3. **Path semantics.** Paths like `data/opcua.db` and `logs/opcua.log` are
   resolved against the current working directory. Under systemd / NSSM,
   set `WorkingDirectory=` / `AppDirectory=` to the project root or the
   relative paths break. See [deploy/edge-opc.service](deploy/edge-opc.service).
4. **Secrets in the file.** `influxdb.token`, OPC-UA `password`, MQTT
   `password`, Thrift credentials all sit in plaintext. Do not commit
   production values; treat the file as a secret.
5. **`mqtt_publisher.enabled = true` without `aiomqtt` installed** silently
   disables the writer. The startup ERROR scrolls off, so the heartbeat
   re-logs a `[CONFIG]` WARNING every minute. `pip install aiomqtt` to fix.
6. **Thrift `TBufferedTransport` requirement.** Don't switch to framed
   transport — the agent will hang on the first call.
7. **Loop-feedback risk** when using both `mqtt` (subscriber) and
   `mqtt_publisher` against the same broker — keep their topic spaces
   disjoint.

---

## See also

- [opc_nodes.json](opc_nodes.json) — OPC-UA node list ([OPC_NODES_README.md](OPC_NODES_README.md)).
- [siemens_nodes.json](siemens_nodes.json), [modbus_tags.json](modbus_tags.json),
  [mqtt_tags.json](mqtt_tags.json) — per-protocol tag files.
- [config/models.py](config/models.py) — authoritative dataclass defaults.
- [config/loader.py](config/loader.py) — parsing logic and merge precedence.
- [deploy/edge-opc.service](deploy/edge-opc.service) — systemd service unit
  using `WorkingDirectory=` and `--service`.

# Multi-Protocol PLC Data Client  v2.2.0

A production-grade Python data acquisition client that reads from **OPC-UA**, **Siemens S7 (Ethernet)**, **Modbus TCP** (AutomationDirect Productivity Series), and **MQTT** brokers simultaneously and writes to multiple storage backends in parallel.

---

## Table of Contents

1. [Features](#features)
2. [Project Structure](#project-structure)
3. [Requirements](#requirements)
4. [Quick Start](#quick-start)
5. [Configuration Reference](#configuration-reference)
   - [config.json](#configjson)
   - [Reconnect Defaults](#reconnect-defaults)
   - [OPC-UA Settings](#opc-ua-settings)
   - [Siemens S7 Settings](#siemens-s7-settings)
   - [Modbus TCP Settings](#modbus-tcp-settings)
   - [MQTT Settings](#mqtt-settings)
   - [Storage Backends](#storage-backends)
   - [REST API & Health](#rest-api--health)
   - [Logging](#logging)
6. [Node Configuration](#node-configuration)
   - [opc_nodes.json (OPC-UA)](#opc_nodesjson--opc-ua)
   - [siemens_nodes.json (S7)](#siemens_nodesjson--s7)
   - [modbus_tags.json (Modbus)](#modbus_tagsjson--modbus)
   - [mqtt_tags.json (MQTT)](#mqtt_tagsjson--mqtt)
   - [Acquisition Modes](#acquisition-modes)
   - [Deadband Filtering](#deadband-filtering)
   - [Aggregation](#aggregation)
7. [Storage Backends Detail](#storage-backends-detail)
8. [REST API Endpoints](#rest-api-endpoints)
9. [Running the Application](#running-the-application)

---

## Features

| Capability | Details |
|---|---|
| **OPC-UA** | Subscription (push) + polling modes, security (username / certificate / mTLS) |
| **Multi-server OPC-UA** | Connect to multiple OPC-UA servers simultaneously; independent reconnect loop, security, and node file per server |
| **Complex OPC-UA types** | Arrays (flatten / JSON / first-element), struct field extraction, enum integer→label mapping, Object node auto-browse |
| **Siemens S7** | Ethernet via python-snap7; DB / M / I / Q areas; all native data types |
| **Modbus TCP** | AutomationDirect Productivity Series via `pymodbus`; JSON tag definitions |
| **MQTT** | Event-driven subscriber via `aiomqtt`; MQTT 3.1 / 3.1.1 / 5.0; topic wildcards (`+`, `#`); TLS / mTLS |
| **SQLite** | WAL-mode, daily rotating tables, configurable retention |
| **InfluxDB 2.x** | Batched async writes; ingest-time stamping; client-side sampling (time/count) |
| **CSV** | Three-file routing: subscription / polling / aggregated |
| **MQTT Publisher** | Forwards every value to a configurable broker; MQTT 3.1 / 3.1.1 / 5.0; per-tag topic template; JSON / raw payload; QoS / retain / TLS |
| **Axeda / ThingWorx Thrift** | TCP / TLS / Windows named pipe / Unix domain socket; tag blacklisting; watchdog |
| **Deadband** | Absolute or percentage – per tag (OPC-UA / Siemens / Modbus / MQTT) |
| **Aggregation** | Average / min / max / sum / count / first / last – per tag (OPC-UA / Siemens) |
| **REST API** | Live values, metrics, health – JSON + optional HTML dashboard |
| **Reconnect** | Exponential back-off; global defaults with per-protocol overrides |

---

## Project Structure

```
opcua_project/
├── main.py                        # Entry point
├── app.py                         # Application wiring + lifecycle
├── config.json                    # Main configuration file  ← edit this
├── opc_nodes.json                 # OPC-UA tag list          ← edit this
├── siemens_nodes.json             # Siemens S7 tag list      ← edit this
├── modbus_tags.json               # Modbus tag definitions   ← edit this
├── mqtt_tags.json                 # MQTT topic subscriptions ← edit this
│
├── config/
│   ├── models.py                  # All configuration dataclasses
│   └── loader.py                  # AppConfig.from_files() factory
│
├── core/
│   ├── enums.py                   # Enumerations (ConnectionState, SiemensDataType …)
│   ├── utils.py                   # VERSION, helpers
│   ├── metrics.py                 # Runtime metrics
│   ├── logging_manager.py         # Rotating file logger + daily level schedule
│   ├── deadband.py                # DeadbandFilter
│   ├── aggregation.py             # AggregationManager
│   └── value_expander.py          # Array / struct / enum expansion ("flatten at the boundary")
│
├── clients/
│   ├── opcua/
│   │   ├── connection.py          # OPC-UA reconnect loop
│   │   ├── subscription.py        # Change-notification handler
│   │   ├── polling.py             # Cyclic polling manager
│   │   └── initial_read.py        # First-read on connect
│   ├── siemens/
│   │   └── connection.py          # S7 reconnect loop + polling groups
│   ├── modbus/
│   │   └── connection.py          # Modbus TCP reconnect loop (Productivity PLC)
│   └── mqtt/
│       └── connection.py          # MQTT subscriber loop (aiomqtt, event-driven)
│
├── writers/
│   ├── csv_writer.py
│   ├── database.py                # SQLite writer
│   ├── influxdb.py
│   ├── mqtt_publisher.py          # MQTT publisher (sink)
│   └── thrift.py                  # Axeda / ThingWorx Thrift writer
│
├── api/
│   ├── rest.py                    # aiohttp REST server
│   └── json_exporter.py           # Periodic JSON file export
│
└── axeda/                         # Auto-generated Thrift stubs (do not edit)
    ├── AgentThriftServices.py
    └── AxedaDataSrcAndCtrl_types.py
```

---

## Requirements

```
Python >= 3.10

# Core
asyncua          # OPC-UA
aiohttp          # REST server

# Optional – install only what you use
python-snap7     # Siemens S7 Ethernet
pymodbus         # Modbus TCP
aiomqtt          # MQTT subscriber
influxdb-client  # InfluxDB 2.x
thrift           # Axeda / ThingWorx
```

Install everything at once:

```bash
pip install asyncua aiohttp python-snap7 pymodbus aiomqtt influxdb-client thrift
```

---

## Quick Start

```bash
# 1. Clone / copy the project
cd opcua_project

# 2. Edit configuration
#    - Set opcua.server_url in config.json
#    - Add your OPC-UA nodes to opc_nodes.json
#    - Optional: enable siemens section and fill siemens_nodes.json
#    - Optional: enable modbus section and edit modbus_tags.json

# 3. Run
python main.py

# Optional arguments
python main.py --config config.json --nodes opc_nodes.json --watchdog
```

The `--watchdog` flag enables automatic restart on unexpected crashes (max 10 restarts/hour). For production use `systemd` or a Docker restart policy instead.

---

## Configuration Reference

### config.json

The file uses JSON with `_comment` / `_notes` keys that are ignored by the loader.  
All sections except `opcua`, `health`, and `logging` are optional.  
At least one storage backend must be enabled (CSV, SQLite, InfluxDB, MQTT publisher, or Thrift).

---

### Reconnect Defaults

OPC-UA, Siemens, Modbus, and MQTT share a common reconnect schema. Values are
resolved with the following priority:

1. `<section>.reconnect.{initial_delay | max_delay | backoff_multiplier}` — per-protocol override
2. `defaults.reconnect.<same>` — global default
3. Per-protocol fallback baked into the loader (MQTT defaults to `5 / 120 / 2.0`; everything else to `5 / 60 / 1.5`)

```jsonc
"defaults": {
  "reconnect": {
    "initial_delay":      5.0,    // First retry wait, seconds
    "max_delay":          60.0,   // Cap on the back-off
    "backoff_multiplier": 1.5     // Multiply delay by this on each failed attempt
  }
}
```

Per-section override example (Siemens retries faster than the global default):
```jsonc
"siemens": {
  "reconnect": {
    "initial_delay":      2.0,
    "max_delay":          30.0,
    "backoff_multiplier": 1.25
  }
}
```

> The Thrift writer uses a different schema (`reconnect_interval_sec` only) and is **not** affected by these defaults.

---

### OPC-UA Settings

Two formats are supported. See [CONFIG_README.md](CONFIG_README.md) for the
full field reference.

**Single-server (backward compatible):**
```jsonc
"opcua": {
  "server_url": "opc.tcp://192.168.0.10:49320",  // REQUIRED
  "subscription_ms": 500,
  "session_timeout_ms": 3600000,
  "keepalive_interval_sec": 30,
  "log_values_to_console": false,
  "polling_startup_delay_sec": 2.0,
  "polling_read_timeout_sec": 5.0,
  "security": { "mode": "none" }
}
```

**Multi-server (new in v2.1):**
```jsonc
"opcua": {
  "servers": {
    "main": {
      "server_url": "opc.tcp://192.168.0.10:49320",
      "security": { "mode": "username", "username": "op", "password": "secret" }
    },
    "line2": {
      "server_url": "opc.tcp://192.168.0.20:49320",
      "nodes_file": "opc_nodes_line2.json",
      "security": { "mode": "none" }
    }
  }
}
```

Each server key becomes the `server_id`. Nodes on non-`"default"` servers are
stored with a `server_id.` prefix (e.g. `poll:line2.Temperature`). All shared
writers (InfluxDB, Thrift, MQTT publisher, SQLite, CSV) receive data from all
servers.

**Security modes:**

| `mode` | Required extra fields |
|---|---|
| `"none"` | — |
| `"username"` | `username`, `password` |
| `"cert"` | `policy`, `security_mode`, `client_cert`, `client_key` |
| `"username_cert"` | All of the above |

Certificate example (Kepware — server cert auto-fetched):
```jsonc
"security": {
  "mode": "cert",
  "policy": "Basic256Sha256",
  "security_mode": "SignAndEncrypt",
  "client_cert": "certs/client.der",
  "client_key":  "certs/client.pem"
}
```

---

### Siemens S7 Settings

Add a `"siemens"` block to `config.json` and set `"enabled": true`.  
The `python-snap7` library must be installed (`pip install python-snap7`).

```jsonc
"siemens": {
  "enabled": false,             // Set true to activate
  "host": "192.168.0.5",        // PLC IP address
  "rack": 0,                    // Rack number (usually 0)
  "slot": 1,                    // Slot number (1 for S7-300/400, 0 for S7-1200/1500)
  "port": 102,                  // ISO-on-TCP port – always 102

  // Reconnect back-off — see "Reconnect Defaults" above.
  // Add a "siemens.reconnect" block to override the global defaults.
  "connect_timeout_sec": 5.0,

  "log_values_to_console": false,
  "nodes_file": "siemens_nodes.json"
}
```

**TIA Portal requirements** (mandatory, otherwise reads will fail):
1. CPU → *Protection & Security* → **Full Access** (or enable *Permit access with PUT/GET communication*)
2. Each accessed DB → *Properties* → *Attributes* → uncheck **Optimized block access**

---

### Modbus TCP Settings

Add a `"modbus"` block to `config.json` and set `"enabled": true`.  
The `pymodbus` library must be installed (`pip install pymodbus`).

```jsonc
"modbus": {
  "enabled": false,               // Set true to activate
  "host": "192.168.0.10",         // PLC IP address
  "port": 502,                    // Modbus TCP port (default 502)
  "slave_id": 1,                  // Modbus unit / slave ID

  "tags_file": "modbus_tags.json",  // JSON tag definition file (see below)

  "byte_order": "big",            // Word order for 32-bit types: "big" | "little"
                                  // "big" = MSW first (Modbus standard)
                                  // "little" = LSW first (some non-standard devices)

  // Reconnect back-off — see "Reconnect Defaults" above.
  // Add a "modbus.reconnect" block to override the global defaults.

  "log_values_to_console": false
}
```

**Tag naming in storage:**  
Modbus values are stored with a `mb:` prefix (e.g. `mb:Tank_Level`) so they never collide with OPC-UA or Siemens tag names.

---

### MQTT Settings

Add an `"mqtt"` block to `config.json` and set `"enabled": true`.  
The `aiomqtt` library must be installed (`pip install aiomqtt`).

MQTT is event-driven — there are no polling intervals. Every PUBLISH on a
subscribed topic is forwarded to all enabled storage backends.

```jsonc
"mqtt": {
  "enabled": false,
  "host": "localhost",            // Broker hostname / IP
  "port": 1883,                   // 1883 = plain TCP, 8883 = TLS
  "client_id": "",                // Empty → auto-generated unique ID
  "keepalive_seconds": 60,        // PINGREQ interval
  "timeout_seconds": 10.0,        // Connect / read timeout
  "qos": 1,                       // 0 | 1 | 2
  "protocol_version": "3.1.1",    // "3.1" | "3.1.1" | "5.0"
  "tags_file": "mqtt_tags.json",

  // Authentication (leave blank for anonymous brokers)
  "username": "",
  "password": "",

  // TLS — set tls_enabled=true and supply ca_cert / client_cert / client_key as needed
  "tls_enabled": false,
  "ca_cert": "",                  // empty + tls_enabled=true → no server cert validation
  "client_cert": "",              // mutual TLS (mTLS) client certificate
  "client_key":  "",              // mutual TLS (mTLS) client key

  // Reconnect back-off — see "Reconnect Defaults" above.
  // MQTT's loader fallback is 5 / 120 / 2.0 (slower retries to avoid broker churn).

  "log_values_to_console": false
}
```

**Tag naming in storage:**  
MQTT values are stored with an `mqtt:` prefix (e.g. `mqtt:Tank_Temperature`).

---

### Storage Backends

#### SQLite

```jsonc
"database": {
  "enabled": true,
  "file": "data/opcua.db",        // Relative or absolute path
  "table_prefix": "opcua_values", // Tables: opcua_values_YYYYMMDD
  "daily_tables": true,           // Rotate to a new table each day
  "retention_days": 7,            // Auto-delete tables older than N days
  "cleanup_time": "02:00",        // Time of day to run cleanup (HH:MM)
  "batch_size": 500,              // Rows per INSERT batch
  "flush_interval_sec": 10.0,
  "store_all_changes": true       // false = skip duplicate consecutive values
}
```

#### CSV

Three output files are created automatically with the mode appended to the base name:
- `opcua_sub.csv` — subscription data
- `opcua_poll.csv` — polling data (OPC-UA polling + Siemens + Modbus)
- `opcua_agg.csv` — aggregated data

```jsonc
"csv": {
  "enabled": true,
  "file": "data/opcua.csv",
  "flush_interval_sec": 2.0
}
```

#### InfluxDB 2.x

```jsonc
"influxdb": {
  "enabled": false,
  "url": "http://localhost:8086",
  "token": "YOUR_INFLUXDB_TOKEN",
  "org": "my-org",
  "bucket": "plc-data",
  "measurement": "machine_values",
  "batch_size": 500,
  "flush_interval_sec": 10.0,
  "max_queue_size": 10000,
  "timeout_ms": 10000,

  // Timestamp source for every point
  "use_ingest_timestamp": false,
  //   false → use the PLC/source timestamp from the read (default; preserves
  //           original sampling time but loses points when the value is static
  //           because Influx upserts identical (tag, ts) pairs).
  //   true  → stamp every point with the gateway's UTC time at enqueue.
  //           Recommended for Kepware/OPC: avoids upserts on tags whose
  //           SourceTimestamp does not change between unchanged polls.

  // Client-side sampling — reduces write rate by filtering points before they
  // hit the queue. Applied per tag.
  "sampling_enabled":      false,
  "sampling_strategy":     "time",   // "time" | "count"
  "sampling_interval_sec": 1.0,      // time strategy: write at most once per N seconds per tag
  "sampling_count":        1         // count strategy: write every Nth point per tag
}
```

#### MQTT Publisher

Forwards every value the gateway receives (from any source — OPC-UA / Siemens /
Modbus / MQTT) to a configurable MQTT broker. Connection is established lazily
on the first flush so a broker outage at startup does not block the rest of
the application.

```jsonc
"mqtt_publisher": {
  "enabled": false,
  "host": "localhost",
  "port": 1883,                       // 1883 plain TCP, 8883 TLS
  "client_id": "",                    // empty → auto-generated
  "keepalive_seconds": 60,
  "timeout_seconds": 10.0,
  "qos": 0,                           // 0 | 1 | 2
  "retain": false,                    // MQTT retain flag
  "protocol_version": "3.1.1",        // "3.1" | "3.1.1" | "5.0"

  // Topic for each message is rendered from this template:
  //   {source}   sub | poll | agg | s7 | mb | mqtt
  //   {name}     bare tag name
  //   {tag_key}  full prefixed key (e.g. "s7:Tank_Level")
  "topic_template": "plc/{source}/{name}",

  // "json" → {"name", "value", "timestamp", "quality", "source"}
  // "raw"  → just the stringified value
  "payload_format":    "json",
  "include_timestamp": true,
  "include_quality":   true,

  // Auth & TLS
  "username": "",
  "password": "",
  "tls": {
    "enabled":     false,
    "ca_cert":     "",                // empty + enabled=true → no server cert validation
    "client_cert": "",                // mutual TLS (mTLS)
    "client_key":  ""
  },

  // Buffering — same writer pattern as InfluxDB / Thrift
  "batch_size":         100,          // messages drained per flush cycle
  "flush_interval_sec": 1.0,
  "max_queue_size":     5000

  // Reconnect back-off — see "Reconnect Defaults" above.
  // Add an "mqtt_publisher.reconnect" block to override the global defaults.
}
```

> **Loop guard.** If the same broker is also used by the `mqtt` source section,
> keep their topic spaces disjoint (e.g. subscribe under `plant/in/#` and publish
> under `plant/out/...`) — otherwise every published message will be re-ingested
> and re-published forever.

**Tag naming on the wire** is whatever your `topic_template` produces. By
default a Siemens tag `Tank_Level` is published to `plc/s7/Tank_Level`; an
OPC-UA subscription tag `Temperature` becomes `plc/sub/Temperature`.

---

#### Axeda / ThingWorx Thrift

Requires the Axeda Agent to be running locally and the stubs in the `axeda/` folder.

```jsonc
"thrift": {
  "enabled": false,

  "connection": {
    "host": "localhost",
    "port": 9089,
    "transport": "tls",          // "tcp" | "tls" | "pipe" | "unix"
    "named_pipe":         "axeda\\agent\\ThriftServer",   // transport=pipe (Windows local agent)
    "unix_socket_path":   "/tmp/ThriftServer",            // transport=unix (Linux/macOS local agent)
    "notify_socket_path": "/tmp/ThriftNotification",      // transport=unix only — agent → client notifications
    "timeout_seconds": 10
  },

  "tls": {
    "enabled": true,
    "ca_cert": "",
    "client_cert": "",
    "client_key": ""
  },

  "auth": {
    "username": "",
    "password": ""               // Must be pre-encrypted with Axeda EProtect
  },

  "device": {
    "model": "",
    "serial": ""                 // Leave blank to auto-detect from agent
  },

  "batch_size": 50,
  "flush_interval_sec": 5.0,
  "max_queue_size": 5000,
  "reconnect_interval_sec": 15.0,
  "health_check_interval_sec": 30.0
}
```

**Transport modes:**

| `transport` | Use case | Required field(s) |
|---|---|---|
| `tcp` | Plain TCP to the Axeda agent | `host`, `port` |
| `tls` | Encrypted TCP (recommended) | `host`, `port`, `tls.*` |
| `pipe` | Windows local agent via named pipe | `named_pipe` |
| `unix` | Linux/macOS local agent via Unix domain socket | `unix_socket_path`, `notify_socket_path` |

Tag names sent to Thrift are prefixed by source and mode:  
OPC-UA: `sub.<n>` / `poll.<n>` / `agg.<n>` — Siemens: `s7:<n>` — Modbus: `mb:<n>` — MQTT: `mqtt:<n>`

---

### REST API & Health

```jsonc
"REST": {
  "rest_host": "0.0.0.0",
  "rest_port": 8081,
  "html_enabled": true,
  "html_refresh_sec": 10
},

"health": {
  "timeout_sec": 5,
  "heartbeat_interval_sec": 60,
  "json_export_enabled": false,
  "json_export_dir": "data/health",
  "json_export_interval_sec": 30
}
```

---

### Logging

```jsonc
"logging": {
  "file": "logs/opcua.log",
  "backup_count": 30,
  "default_level": "INFO",       // DEBUG | INFO | WARNING | ERROR
  "daily_levels": {
    "Saturday": "WARNING",
    "Sunday": "WARNING"
  }
}
```

---

## Node Configuration

### opc_nodes.json — OPC-UA

```jsonc
{
  "defaults": {
    "mode": "polling",
    "polling_interval_ms": 30000,
    "deadband": { "type": "none", "value": 0 },
    "aggregation": { "type": "none" }
  },

  "nodes": [
    // Standard scalar node
    {
      "node_id": "ns=2;s=Machine.Temperature",
      "name": "Temperature",
      "mode": "subscription"
    },

    // Integer → string enum
    {
      "node_id": "ns=2;s=Machine.State",
      "name": "MachineState",
      "mode": "subscription",
      "enum_map": { "0":"Stopped", "1":"Running", "2":"Fault" }
    },

    // Array → named individual tags
    {
      "node_id": "ns=2;s=Zones.Temperatures",
      "name": "ZoneTemp",
      "mode": "polling",
      "polling_interval_ms": 1000,
      "array_mode": "flatten",
      "array_names": ["Zone1", "Zone2", "Zone3", "Zone4"]
    },

    // Struct → extracted fields
    {
      "node_id": "ns=2;s=Pump1",
      "name": "Pump1",
      "mode": "subscription",
      "struct_fields": ["Speed_rpm", "Current_A", "Running"]
    },

    // Object node → auto-browse Variable children at startup
    {
      "node_id": "ns=2;s=Conveyor1",
      "name": "Conveyor1",
      "mode": "polling",
      "polling_interval_ms": 500,
      "browse_children": true
    },

    // Aggregated energy counter
    {
      "node_id": "ns=2;s=Machine.EnergyCounter",
      "name": "Energy_kWh",
      "mode": "polling",
      "polling_interval_ms": 1000,
      "aggregation": {
        "type": "average",
        "interval": "hour",
        "align_to_interval": true
      }
    }
  ]
}
```

See [OPC_NODES_README.md](OPC_NODES_README.md) for the complete field
reference including all array, struct, enum, and browse options.

---

### siemens_nodes.json — S7

```jsonc
{
  "defaults": {
    "area": "DB",
    "db_number": 1,
    "data_type": "REAL",
    "polling_interval_ms": 1000,
    "deadband": { "type": "none", "value": 0.0 },
    "aggregation": { "type": "none" }
  },

  "nodes": [
    {
      "name": "Tank_Level",            // REQUIRED – tag name in storage
      "area": "DB",
      "db_number": 1,
      "byte_offset": 0,               // REQUIRED – byte address from TIA Portal
      "data_type": "REAL",
      "polling_interval_ms": 500,
      "deadband": { "type": "absolute", "value": 0.5 }
    },
    {
      "name": "Machine_Running",
      "area": "DB",
      "db_number": 1,
      "byte_offset": 14,
      "data_type": "BOOL",
      "bit_offset": 0                 // Bit 0–7 within the byte
    },
    {
      "name": "DI_StartButton",
      "area": "I",                    // Process input image
      "byte_offset": 0,
      "data_type": "BOOL",
      "bit_offset": 0,
      "polling_interval_ms": 200
    }
  ]
}
```

**Supported S7 data types:**

| `data_type` | S7 type | Bytes | Python type |
|---|---|---|---|
| `BOOL` | BOOL | 1 (bit extracted) | `bool` |
| `BYTE` | BYTE | 1 | `int` |
| `INT` | INT | 2 | `int` (signed) |
| `UINT` | UINT | 2 | `int` (unsigned) |
| `WORD` | WORD | 2 | `int` (raw) |
| `DINT` | DINT | 4 | `int` (signed) |
| `DWORD` | DWORD | 4 | `int` (raw) |
| `REAL` | REAL | 4 | `float` (IEEE 754) |
| `LREAL` | LREAL | 8 | `float` (double) |

**Supported S7 memory areas:**

| `area` | S7 area | Notes |
|---|---|---|
| `DB` | Data Block | Requires `db_number` |
| `M` | Bit Memory (Merker) | `db_number` ignored |
| `I` | Process Input Image | `db_number` ignored |
| `Q` | Process Output Image | `db_number` ignored |

---

### modbus_tags.json — Modbus

Edit this file directly — no PLC software export required.  
Each tag needs a **name**, a standard Modbus **register** address, and a **data_type**.  
Per-tag **polling_interval_ms** and **deadband** are optional and fall back to the `defaults` block.

```jsonc
{
  "defaults": {
    "polling_interval_ms": 1000,
    "data_type": "FLOAT",
    "deadband": { "type": "none", "value": 0.0 }
  },

  "tags": [
    {
      "name": "Tank_Level",
      "register": 40001,           // Holding register (read/write)
      "data_type": "FLOAT",        // 2 registers, IEEE 754
      "polling_interval_ms": 500,
      "deadband": { "type": "absolute", "value": 0.5 },
      "comment": "Tank fill level in mm"
    },
    {
      "name": "Setpoint_INT",
      "register": 40011,
      "data_type": "INT",          // 1 register, signed 16-bit
      "polling_interval_ms": 2000
    },
    {
      "name": "Pump_Running",
      "register": 1,               // Coil (read/write BOOL)
      "data_type": "BOOL",
      "polling_interval_ms": 500
    },
    {
      "name": "DI_Start_Button",
      "register": 10001,           // Discrete input (read-only BOOL)
      "data_type": "BOOL",
      "polling_interval_ms": 200
    },
    {
      "name": "Analog_In_1",
      "register": 30001,           // Input register (read-only)
      "data_type": "UINT",
      "polling_interval_ms": 500
    }
  ]
}
```

**Register address ranges:**

| Range | Area | Access | Typical types |
|---|---|---|---|
| `00001` – `09999` | Coils | Read / Write | BOOL |
| `10001` – `19999` | Discrete Inputs | Read only | BOOL |
| `30001` – `39999` | Input Registers | Read only | INT / UINT / FLOAT |
| `40001` – `49999` | Holding Registers | Read / Write | INT / UINT / FLOAT / DINT / DWORD |

**Supported data types:**

| `data_type` | Registers | Description |
|---|---|---|
| `BOOL` | 1 coil / discrete | Boolean |
| `INT` | 1 | Signed 16-bit integer |
| `UINT` | 1 | Unsigned 16-bit integer |
| `WORD` | 1 | Raw unsigned 16-bit (alias for UINT) |
| `FLOAT` | 2 | IEEE 754 32-bit float |
| `DINT` | 2 | Signed 32-bit integer |
| `DWORD` | 2 | Unsigned 32-bit integer |

> **32-bit word order:** use `"byte_order": "big"` (default, Modbus standard – MSW first) or `"byte_order": "little"` for non-standard devices that send LSW first.

---

### mqtt_tags.json — MQTT

Each tag binds a storage **name** to a broker **topic**. MQTT topic
wildcards are supported: `+` matches a single level, `#` matches every level
underneath. Per-tag **deadband** is optional and falls back to the file-level
`defaults` block.

```jsonc
{
  "defaults": {
    "data_type": "float",
    "deadband": { "type": "none", "value": 0.0 }
  },

  "tags": [
    {
      "name":      "Tank_Temperature",
      "topic":     "factory/tank1/temperature",
      "data_type": "float",
      "deadband":  { "type": "absolute", "value": 0.5 }
    },
    {
      "name":      "Pump_Running",
      "topic":     "factory/pump1/status",
      "data_type": "bool",
      "comment":   "Payload: '1' / 'true' / 'on' → True, anything else → False"
    },
    {
      "name":      "Conveyor_Speed",
      "topic":     "factory/conveyor/+/speed",   // '+' matches one level
      "data_type": "float"
    },
    {
      "name":      "Line1_All",
      "topic":     "factory/line1/#",            // '#' matches every sub-topic
      "data_type": "string"
    }
  ]
}
```

**Supported MQTT data types:** `float`, `int`, `bool`, `string`. Payloads are
decoded as UTF-8 and parsed according to `data_type`.

---

### Acquisition Modes

| Mode | How it works | When to use |
|---|---|---|
| `subscription` | OPC-UA server pushes value on change | Fast, event-driven signals |
| `polling` | Client reads at a fixed interval | PLCs without subscription support, Siemens S7, Modbus |
| `event` (MQTT) | Broker pushes every PUBLISH on the subscribed topic | MQTT brokers — no interval applies |

Siemens S7 and Modbus tags use polling. OPC-UA supports both polling and
subscription per tag. MQTT is purely event-driven.

---

### Deadband Filtering

Suppresses noise — a new value is only stored if the change exceeds the threshold.

**OPC-UA and Siemens** — configured per tag in the node file:
```jsonc
"deadband": {
  "type": "absolute",   // "none" | "absolute" | "percent"
  "value": 0.5
}
```

**Modbus and MQTT** — configured per tag in `modbus_tags.json` / `mqtt_tags.json` under each tag's `deadband` key, or in the file-level `defaults.deadband` block. Bool tags always pass through on change.

---

### Aggregation

Computes a statistical function over a time window and writes one record per interval. Supported for OPC-UA and Siemens tags. Modbus and MQTT tags use raw polled / received values (no aggregation).

```jsonc
"aggregation": {
  "type": "average",          // none|average|min|max|sum|count|first|last
  "interval": "hour",         // minute | hour | day | custom_seconds
  "custom_seconds": 300,      // only used when interval = "custom_seconds"
  "align_to_interval": true   // true = flush at :00, false = from first sample
}
```

---

## Storage Backends Detail

All enabled backends receive every value. Each backend has its own independent queue.

| Backend | Queue | Batch | Flush |
|---|---|---|---|
| SQLite | 10 000 rows | `batch_size` rows | Every `flush_interval_sec` |
| InfluxDB | 10 000 points | `batch_size` points | Every `flush_interval_sec` |
| MQTT Publisher | 5 000 messages | `batch_size` messages | Every `flush_interval_sec` |
| Thrift | 5 000 items | `batch_size` items | Every `flush_interval_sec` |
| CSV | — | — | Every `flush_interval_sec` |

**Tag key prefixes used in storage:**

| Protocol | Key format | Example |
|---|---|---|
| OPC-UA subscription | `sub:<name>` | `sub:Machine_Temp` |
| OPC-UA polling | `poll:<name>` | `poll:Machine_Pressure` |
| OPC-UA aggregation | `agg:<name>` | `agg:Energy_kWh` |
| Siemens S7 | `s7:<name>` | `s7:Tank_Level` |
| Modbus | `mb:<name>` | `mb:Motor_Speed` |
| MQTT | `mqtt:<name>` | `mqtt:Tank_Temperature` |

---

## REST API Endpoints

The REST server starts automatically on `rest_host:rest_port` (default `0.0.0.0:8081`).

| Method | Path | Description |
|---|---|---|
| `GET` | `/health` | Connection state, uptime, queue sizes |
| `GET` | `/metrics` | Updates, errors/hour, plus per-sink stats (`csv`, `sqlite`, `influxdb`, `mqtt_publisher`) |
| `GET` | `/values` | Last known value for every node (all protocols) |
| `GET` | `/nodes` | Node configuration list |
| `GET` | `/` | HTML dashboard (if `html_enabled: true`) |

```bash
curl http://localhost:8081/health
curl http://localhost:8081/values
```

---

## Running the Application

```bash
# Standard run
python main.py

# Custom config paths
python main.py --config /etc/plc/config.json --nodes /etc/plc/opc_nodes.json

# With automatic restart watchdog
python main.py --watchdog

# systemd service (recommended for production)
systemctl enable --now opcua-client
```

**systemd service example** (`/etc/systemd/system/opcua-client.service`):

```ini
[Unit]
Description=Multi-Protocol PLC Data Client
After=network.target

[Service]
Type=simple
WorkingDirectory=/opt/opcua_project
ExecStart=/usr/bin/python3 main.py
Restart=on-failure
RestartSec=10
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
```

<!-- VELOTIC-LEGAL-START (INTERIM) -->
### Disclaimer
This sample code is not a Velotic product, is not supported by Velotic, and has not been reviewed for security. Velotic will not accept support cases for it and has no obligation to maintain, update or fix it. It was written for specific product versions at a specific point in time and may not work with other versions. You assume all risk of using it, including security risk.

### License
MIT License

Copyright (c) 2026 InnovatePro Management USA LLC d/b/a Velotic

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
<!-- VELOTIC-LEGAL-END -->

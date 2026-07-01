# Adding a New Protocol – Step-by-Step Guide

This document walks through every file that must change when wiring in a new
data source.  The MQTT connector that ships in `clients/mqtt/` is the
reference implementation.  Every bullet below maps to a concrete line or
block in that implementation.

---

## Overview

A new protocol consists of **two parts**:

| Part | Location | Purpose |
|------|----------|---------|
| **Client** | `clients/<proto>/connection.py` | Connects to the source, reads values, calls sinks |
| **Config** | `config/models.py` + `config/loader.py` | Typed settings, loaded from `config.json` |

Writers (sinks) that *receive* values are separate.  Use `templates/WRITER_TEMPLATE.py`
if you want to add a new destination (e.g. Kafka, Webhook).

---

## Step 1 — Create the client folder

```
clients/
  <proto>/
    __init__.py          ← empty file
    connection.py        ← copy PROTOCOL_CLIENT_TEMPLATE.py here
```

Search-replace `PROTO` in the template with your protocol prefix (e.g. `mqtt`,
`bacnet`, `fins`).  That prefix becomes the tag-key namespace: `mqtt:TankTemp`.

---

## Step 2 — Write the tag dataclass and loader

In `connection.py`, define a `@dataclass` for one tag.  Required fields:

```python
@dataclass
class MQTTTag:
    name:               str          # human name → tag key suffix
    topic:              str          # protocol-specific address
    deadband_type:      str = "none" # "none" | "absolute" | "percent"
    deadband_value:     float = 0.0
    comment:            str = ""
```

Then write `load_tags(tags_file: str) -> List[MQTTTag]` that reads a JSON file,
applies defaults, validates types, and checks for duplicate names.

---

## Step 3 — Add the config dataclass

Add a `@dataclass` to `config/models.py`.  Always include these fields:

```python
@dataclass
class MQTTConfig:
    enabled:                      bool  = False
    host:                         str   = "localhost"
    port:                         int   = 1883
    tags_file:                    str   = "mqtt_tags.json"
    initial_reconnect_delay:      float = 5.0
    max_reconnect_delay:          float = 120.0
    reconnect_backoff_multiplier: float = 2.0
    log_values_to_console:        bool  = False
    # …protocol-specific fields…
```

---

## Step 4 — Wire the loader

**`config/loader.py`** — two places:

### 4a. Add the field to `AppConfig`

```python
@dataclass
class AppConfig:
    # … existing fields …
    modbus: ModbusConfig = field(default_factory=ModbusConfig)
    mqtt:   MQTTConfig   = field(default_factory=MQTTConfig)   # ← add this
```

### 4b. Parse it in `from_files()`

```python
# inside AppConfig.from_files(), after the modbus block:
mqtt_cfg = cfg.get("mqtt", {})
mqtt = MQTTConfig(
    enabled                      = mqtt_cfg.get("enabled",                      False),
    host                         = mqtt_cfg.get("host",                         "localhost"),
    port                         = mqtt_cfg.get("port",                         1883),
    tags_file                    = mqtt_cfg.get("tags_file",                    "mqtt_tags.json"),
    initial_reconnect_delay      = mqtt_cfg.get("initial_reconnect_delay",      5.0),
    max_reconnect_delay          = mqtt_cfg.get("max_reconnect_delay",          120.0),
    reconnect_backoff_multiplier = mqtt_cfg.get("reconnect_backoff_multiplier", 2.0),
    log_values_to_console        = mqtt_cfg.get("log_values_to_console",        False),
    # …
)
```

Then pass it into the constructor at the bottom of `from_files()`:

```python
return cls(
    # … existing fields …
    mqtt=mqtt,
)
```

---

## Step 5 — Create the tag file

Create `mqtt_tags.json` (or copy the example from the project root):

```json
{
  "defaults": {
    "data_type": "float",
    "deadband": { "type": "none", "value": 0.0 }
  },
  "tags": [
    {
      "name":    "Tank_Temperature",
      "topic":   "factory/tank1/temperature",
      "deadband": { "type": "absolute", "value": 0.5 }
    }
  ]
}
```

---

## Step 6 — Wire `app.py`

### 6a. Import the connection loop

```python
from clients.mqtt.connection import mqtt_connection_loop
```

### 6b. Add a startup log line (inside `Application.run()`)

```python
logger.info(
    f"Protocols: OPC-UA=ON, "
    f"Siemens/S7={'ON' if self.config.siemens.enabled else 'OFF'}, "
    f"Modbus={'ON' if self.config.modbus.enabled else 'OFF'}, "
    f"MQTT={'ON' if self.config.mqtt.enabled else 'OFF'}"   # ← add
)
```

### 6c. Spawn the task

```python
if self.config.mqtt.enabled:
    self.tasks.append(asyncio.create_task(
        mqtt_connection_loop(
            self.config,
            self.csv_writer,
            self.db_writer,
            self.influx_writer,
            self.thrift_writer,
            self.metrics,
            logger,
            self.shutdown_event,
        ),
        name="mqtt",
    ))
    logger.info(
        f"MQTT: {self.config.mqtt.host}:{self.config.mqtt.port} "
        f"tags_file={self.config.mqtt.tags_file}"
    )
```

### 6d. Shutdown flush (if your protocol has a writer/queue)

For a pure subscriber like MQTT the client itself has no queue — all values
are forwarded immediately to the sinks — so no extra flush is needed in
`_shutdown()`.  If you also created a `WRITERWriter`, add:

```python
if self.mqtt_writer:
    while self.mqtt_writer._queue:
        await self.mqtt_writer.flush()
    await self.mqtt_writer.close()
```

---

## Step 7 — Add the config.json section

```json
"mqtt": {
  "enabled":  false,
  "host":     "localhost",
  "port":     1883,
  "client_id": "",
  "keepalive_seconds": 60,
  "timeout_seconds":   10,
  "qos":      1,
  "tags_file": "mqtt_tags.json",
  "username": "",
  "password": "",
  "tls": {
    "enabled":     false,
    "ca_cert":     "",
    "client_cert": "",
    "client_key":  ""
  },
  "initial_reconnect_delay":      5.0,
  "max_reconnect_delay":          120.0,
  "reconnect_backoff_multiplier": 2.0,
  "log_values_to_console":        false
}
```

Set `enabled: true` when you're ready to test.

---

## Step 8 — Register the library in `install.py`

```python
OPTIONAL_PACKAGES = {
    "opcua":   (["asyncua"],          "opcua.enabled"),
    "siemens": (["python-snap7"],     "siemens.enabled"),
    "modbus":  (["pymodbus>=3.0"],    "modbus.enabled"),
    "mqtt":    (["aiomqtt"],          "mqtt.enabled"),   # ← add
    "influxdb":([…],                  "influxdb.enabled"),
}
```

---

## Step 9 — Add to `requirements.txt`

```
aiomqtt>=1.0
```

---

## Step 10 — Verify

```bash
python install.py --check       # checks all enabled packages are installed
python -c "from clients.mqtt.connection import mqtt_connection_loop; print('OK')"
python -c "from config.loader import AppConfig; c = AppConfig.from_files('config.json', 'opc_nodes.json'); print(c.mqtt)"
```

---

## Common mistakes

| Symptom | Cause |
|---------|-------|
| `AttributeError: 'AppConfig' object has no attribute 'mqtt'` | Forgot Step 4a (field in AppConfig) |
| `FileNotFoundError: mqtt_tags.json` | Tag file missing or wrong path in config.json |
| `RuntimeError: aiomqtt is not installed` | `pip install aiomqtt` not run |
| Values silently not stored | `await` inside `storage_tasks.append()` — never do this |
| All tags report "name collision" | Two tags share the same `name` field in the JSON |
| Wildcard topics not matching | `_topic_matches()` is only called for topics not in the index; check the filter string |

---

## Tag-key prefix reference

```
sub:<n>    OPC-UA subscription
poll:<n>   OPC-UA polling
agg:<n>    OPC-UA aggregation
s7:<n>     Siemens S7
mb:<n>     Modbus TCP
mqtt:<n>   MQTT
```

Always use `<prefix>:<name>` so values from different protocols with the
same tag name never overwrite each other in the sinks.

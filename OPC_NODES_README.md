# `opc_nodes.json` — OPC-UA node list reference

Companion documentation for [`opc_nodes.json`](opc_nodes.json). Defines which
OPC-UA nodes the gateway reads, how it reads them (subscription vs. polling),
and per-node behaviour (deadband, aggregation, sink-specific intervals).

This file is loaded by [`config/loader.py`](config/loader.py) into a list of
[`NodeConfig`](config/models.py) objects at startup. Edits require a
restart — the file is not hot-reloaded.

---

## Top-level structure

```jsonc
{
  "_documentation": { ... },   // OPTIONAL inline help; ignored by the loader
  "defaults":       { ... },   // applied to every node unless overridden
  "nodes":          [ ... ]    // array of node objects
}
```

| Key | Type | Required | Notes |
|---|---|---|---|
| `_documentation` | object | no | Free-form. Anything starting with `_` is ignored — use it for inline notes. |
| `defaults` | object | no | Default values applied to every node entry that does not specify the same key. |
| `nodes` | array | **yes** | The list of OPC-UA nodes to read. |

---

## Per-node fields

Each entry inside `nodes` is an object with these keys:

| Key | Type | Required | Default | Description |
|---|---|---|---|---|
| `node_id` | string | **yes** | — | OPC-UA NodeId, e.g. `ns=2;s=Tag.Path`. Identifies the node in the server's address space. |
| `name` | string | **yes** | — | Human-readable tag name. Used as the column / tag key in every sink (CSV, SQLite, Influx, MQTT, Thrift). **Must be unique within the file.** |
| `mode` | string | no | from `defaults.mode` or `subscription` | `"subscription"` (event-driven push) or `"polling"` (cyclic read). |
| `polling_interval_ms` | integer | no | from `defaults.polling_interval_ms` or `500` | Cycle period for polling mode. Also gates CSV / SQLite / Thrift / MQTT-pub write rate when no per-sink override is set. Ignored for subscriptions. |
| `influxdb_polling_interval_ms` | integer | no | from `defaults` or `0` | Per-node InfluxDB write interval. `0` = no override. See [Sink-specific intervals](#sink-specific-intervals) below. |
| `mqtt_polling_interval_ms` | integer | no | from `defaults` or `0` | Per-node MQTT publisher write interval. Same semantics as `influxdb_polling_interval_ms`. `0` = follow the slow-sink rate. |
| `deadband` | object | no | from `defaults` or `{type:"none", value:0}` | Filter unchanged values. See [Deadband](#deadband). |
| `aggregation` | object | no | from `defaults` or `{type:"none"}` | Time-window aggregation. See [Aggregation](#aggregation). |
| `array_mode` | string | no | `"scalar"` | How to expand array values: `"scalar"` / `"flatten"` / `"json"` / `"first"`. See [Arrays](#arrays). |
| `array_names` | array | no | `[]` | Custom element names for `array_mode="flatten"`. Falls back to auto-names `Name[0]`, `Name[1]`... when empty or shorter than the array. |
| `struct_fields` | array | no | `[]` | Explicit struct field names to extract from a decoded OPC-UA struct. Empty = auto-discover all public fields. See [Structs](#structs). |
| `enum_map` | object | no | `{}` | Map integer values to string labels, e.g. `{"0":"Stopped","1":"Running","2":"Fault"}`. See [Enums](#enums). |
| `browse_children` | boolean | no | `false` | When `true`, treat `node_id` as an OPC-UA Object node and auto-discover its Variable children at startup. Discovered children inherit all other fields from this entry. See [Object browse](#object-browse). |
| `browse_depth` | integer | no | `1` | Maximum recursion depth for object browse. `1` = direct Variable children only; `2` = children + their children. |
| `browse_filter` | string | no | `"variables"` | `"variables"` = discover Variable nodes only; `"all"` = Variables and Object nodes (Objects are browsed recursively up to `browse_depth`). |
| `server_id` | string | no | `"default"` | Which OPC-UA server this node belongs to. See [CONFIG_README.md](CONFIG_README.md) for multi-server setup. |

### How defaults are merged

The loader applies a one-level fallback:

1. If a node specifies a key, use the node's value.
2. Otherwise, use `defaults.<key>`.
3. Otherwise, use the dataclass default in [`config/models.py`](config/models.py).

There is no deep merge — `deadband` and `aggregation` are taken whole from
whichever level provides them. So if you want most nodes to use the default
deadband but one node to override only `value`, you must specify the entire
`{"type": "...", "value": ...}` block on that node.

---

## Modes

### `subscription` (recommended for low-frequency change events)

The OPC-UA server pushes value changes to the client over a monitored item
subscription. There is no fixed cadence — you only see traffic when the value
changes (subject to the server's sampling interval and your deadband).

- Best for status flags, counters, and slow-moving values.
- Latency is determined by the server's sampling rate and `subscription_ms`
  in [`config.json`](config.json) → `opcua.subscription_ms`.
- `polling_interval_ms` is **ignored** when `mode = "subscription"`.

### `polling` (recommended for snapshots, rate-controlled sampling)

The client reads the cached value from the OPC-UA server's address space on a
fixed cycle. Useful when you want a known sample rate regardless of whether
the value is changing.

- The reads are batched into groups by `polling_interval_ms` — every node
  with the same interval shares one asyncio task.
- The "loop tick rate" can be faster than `polling_interval_ms` if a per-node
  sink override (Influx or MQTT-pub) requires it. See below.

---

## Sink-specific intervals

The two override fields let you publish to fast time-series sinks at a higher
rate than the slow ones, **per node**:

| Field | Affects | `0` means |
|---|---|---|
| `influxdb_polling_interval_ms` | InfluxDB writer only | Follow `polling_interval_ms`. |
| `mqtt_polling_interval_ms` | MQTT publisher writer only | Follow the **slow-sink** rate (= `polling_interval_ms`). |

### Decision matrix

For a node with `polling_interval_ms = 30000`:

| `influxdb_polling_interval_ms` | `mqtt_polling_interval_ms` | Loop tick | CSV/DB/Thrift | Influx | MQTT-pub |
|---|---|---|---|---|---|
| `0` | `0` | 30 s | 30 s | 30 s | 30 s |
| `1000` | `0` | **1 s** | 30 s | 1 s | 30 s |
| `1000` | `1000` | **1 s** | 30 s | 1 s | 1 s |
| `0` | `1000` | **1 s** | 30 s | 30 s | 1 s |
| `5000` | `0` | 30 s | 30 s | 5 s (throttled) | 30 s |

Rules:
- The asyncio loop ticks at `min(polling_interval_ms, influxdb_polling_interval_ms_if_>0, mqtt_polling_interval_ms_if_>0)`.
- Slow sinks (CSV / SQLite / Thrift) are always throttled to `polling_interval_ms`.
- An override **larger** than `polling_interval_ms` simply throttles its own sink without affecting loop tick.

### Why fast loops + slow sinks?

This pattern lets one node serve two workloads: high-resolution time-series
in InfluxDB / MQTT for analytics, and human-readable snapshots in CSV /
SQLite / ThingWorx at a manageable rate.

---

## Deadband

Filters out value changes smaller than a threshold. The filter runs **before**
any sink write — filtered values are silently dropped.

```jsonc
"deadband": {
  "type":  "absolute",   // "none" | "absolute" | "percent"
  "value": 0.5
}
```

| `type` | `value` interpretation |
|---|---|
| `"none"` | No filter; every value passes. `value` is ignored. |
| `"absolute"` | Pass only when `abs(new - last) >= value`. Useful for raw engineering units. |
| `"percent"` | Pass only when `abs((new - last) / last) * 100 >= value`. Useful for relative noise filtering. |

The filter uses the **first observed value** as the baseline; subsequent
filtered values do not update the baseline (so a value that drifts in small
steps still passes once total drift exceeds the threshold).

---

## Aggregation

Replaces raw value updates with windowed summaries. Useful for sinks that
should only receive one row per minute / hour rather than every individual
sample.

```jsonc
"aggregation": {
  "type":              "average",    // see table below
  "interval":          "minute",     // "minute" | "hour" | "day" | "custom_seconds"
  "custom_seconds":    300,          // only used when interval = "custom_seconds"
  "align_to_interval": true          // align the window to the wall clock
}
```

| `type` | Output |
|---|---|
| `"none"` | No aggregation; raw values pass through. |
| `"average"` | Arithmetic mean of the window. |
| `"min"` | Minimum value seen in the window. |
| `"max"` | Maximum value seen in the window. |
| `"sum"` | Sum of all values. |
| `"count"` | Number of samples received. |
| `"first"` | First sample of the window. |
| `"last"` | Last sample of the window. |

When aggregation is active, the node's tag key is prefixed `agg:` in sinks
that distinguish source (Thrift, MQTT-pub `{source}` template, etc.).

`align_to_interval = true` means the first window starts at the next round
minute / hour / day boundary so the summaries land on predictable timestamps.
Set to `false` to start the window at process startup time.

---

---

## Complex value types

OPC-UA servers can deliver values that are not plain scalars: arrays of
measurements, structured types (UDTs), integer enumerations, and whole object
trees. The fields in this section control how the gateway expands them into the
flat `(name, value)` pairs that every sink writer expects.

**Expansion happens once, before deadband and aggregation.** All downstream
pipeline stages are unchanged — they receive normal scalar pairs regardless of
the original OPC-UA type.

---

### Arrays

An OPC-UA Variable whose value is a list (e.g. zone temperatures, recipe steps,
alarm codes) can be stored in four ways, controlled by `array_mode`:

| `array_mode` | Output | Use when |
|---|---|---|
| `"scalar"` *(default)* | The list is serialised to a JSON string automatically, with a log warning. | You did not expect an array — the warning tells you to fix the config. |
| `"flatten"` | N separate `(Name[i], value)` pairs, one per element. | You want each element as an independent time-series. |
| `"json"` | One `(Name, "[v0, v1, v2, ...]")` pair — JSON string. | You want the whole array as a single text field. |
| `"first"` | One `(Name, value[0])` pair — index 0 only. | The array always has one meaningful value at index 0. |

#### `flatten` with auto-names

```jsonc
{
  "node_id": "ns=2;s=PLC.Zone.Temperatures",
  "name": "ZoneTemps",
  "mode": "polling",
  "polling_interval_ms": 1000,
  "array_mode": "flatten"
}
```

Written tags: `poll:ZoneTemps[0]`, `poll:ZoneTemps[1]`, `poll:ZoneTemps[2]`, ...

#### `flatten` with custom names

```jsonc
{
  "node_id": "ns=2;s=PLC.Zone.Temperatures",
  "name": "ZoneTemps",
  "array_mode": "flatten",
  "array_names": ["Zone1_Temp", "Zone2_Temp", "Zone3_Temp", "Zone4_Temp"]
}
```

Written tags: `poll:Zone1_Temp`, `poll:Zone2_Temp`, ... (auto-names used for
elements beyond the end of `array_names`).

#### `json` — single blob

```jsonc
{ "node_id": "ns=2;s=PLC.Recipe.Steps", "name": "RecipeSteps", "array_mode": "json" }
```

Written: `poll:RecipeSteps` = `"[12.5, 8.0, 15.0]"`

> **Deadband note.** Deadband on array nodes compares the whole list object,
> not individual elements. `float([...])` raises `TypeError`, which the filter
> catches and treats as "pass" — array nodes always bypass deadband. Configure
> deadband per element by using `flatten` and separate node entries.

---

### Structs

asyncua automatically decodes OPC-UA structured types (UDTs) into Python
`@dataclass` objects when the server provides type information. The gateway
extracts named fields and writes each as an independent `Name.FieldName` tag.

#### Auto-discover all fields

```jsonc
{
  "node_id": "ns=2;s=PLC.Pump1.Diagnostics",
  "name": "Pump1",
  "mode": "polling",
  "polling_interval_ms": 500
}
```

asyncua decodes the struct → gateway discovers fields via `dataclasses.fields()`.
Written: `poll:Pump1.Temperature`, `poll:Pump1.Pressure`, `poll:Pump1.FlowRate`, ...

#### Explicit field list

```jsonc
{
  "node_id": "ns=2;s=PLC.Sensor1",
  "name": "Sensor1",
  "mode": "subscription",
  "struct_fields": ["Temperature", "Pressure", "FlowRate"]
}
```

Written: `sub:Sensor1.Temperature`, `sub:Sensor1.Pressure`, `sub:Sensor1.FlowRate`

Extra fields present in the struct but not in `struct_fields` are silently
ignored. Fields listed in `struct_fields` that are absent from the struct are
logged as a warning.

> **Undecoded structs.** If the server does not provide type information,
> asyncua returns an `ExtensionObject` with a raw binary `Body`. The gateway
> logs a warning and stores the body as a hex string. To enable automatic
> decoding, call `client.load_type_definitions()` before the connection loop.

> **Aggregation on struct fields is not supported in v1.** The aggregation
> manager buffers by `node_id` — struct fields do not have separate node IDs.
> Create separate node entries for fields that need aggregation.

---

### Enums

An OPC-UA Variable that returns an integer whose meaning is a named state
(machine mode, valve position, alarm code) can be mapped to a human-readable
label via `enum_map`.

```jsonc
{
  "node_id": "ns=2;s=PLC.Machine.State",
  "name": "MachineState",
  "mode": "subscription",
  "enum_map": {
    "0": "Stopped",
    "1": "Running",
    "2": "Fault",
    "3": "Maintenance"
  }
}
```

Stored value: `"Running"` instead of `1`.

Rules:
- The map is applied **before** sink dispatch (before deadband and aggregation).
- Keys are strings; the gateway converts integer/float node values to
  `str(int(value))` before lookup.
- Unmapped values pass through unchanged (the original integer is stored).
- Does not apply to array or struct values.

---

### Object browse

When an OPC-UA Object node contains multiple Variable children (a tag group, a
UDT instance), you can let the gateway discover them automatically at startup
rather than listing every child `node_id` by hand.

```jsonc
{
  "node_id": "ns=2;s=PLC.ConveyorLine",
  "name": "Conveyor",
  "mode": "polling",
  "polling_interval_ms": 500,
  "browse_children": true
}
```

At connection time the gateway browses the Object node and injects the
discovered Variables as concrete NodeConfig entries. Each discovered node:
- Inherits **all** settings from the parent entry (`mode`, `polling_interval_ms`,
  `deadband`, `aggregation`, `influxdb_polling_interval_ms`, etc.)
- Gets `name = "Conveyor.BrowseName"` (dot notation, consistent with struct fields)
- Has `browse_children = false` so it is not re-browsed recursively

Example — discovers `Conveyor.Speed`, `Conveyor.Current`, `Conveyor.Temperature`,
all polling at 500 ms with the same deadband settings as the parent.

#### Deep browse

```jsonc
{
  "node_id": "ns=2;s=PLC.Machine",
  "name": "Machine",
  "mode": "subscription",
  "browse_children": true,
  "browse_depth": 2,
  "browse_filter": "all"
}
```

`browse_filter = "all"` descends into nested Object nodes up to
`browse_depth = 2` levels. Discovers e.g.:
- `Machine.Axis1.Position`
- `Machine.Axis1.Velocity`
- `Machine.Axis2.Position`

#### Browse behaviour on reconnect

`_expand_browse_nodes()` runs inside `async with client:` on **every reconnect**.
Tags added or removed from the server's address space while the gateway was
disconnected are automatically picked up.

#### `browse_filter` reference

| Value | Discovers |
|---|---|
| `"variables"` *(default)* | `NodeClass.Variable` children only (one level) |
| `"all"` | `NodeClass.Variable` + `NodeClass.Object` children, recursively up to `browse_depth` |

---

## Worked examples

### Minimal node (everything from defaults)

```jsonc
{ "node_id": "ns=2;s=SIG.SN0001.iSteamSupplyTemp", "name": "i_iSteamSupplyTemp" }
```

### Force one node into subscription mode

```jsonc
{
  "node_id": "ns=2;s=SIG.SN0001.diCDAState",
  "name":    "i_diCDAState",
  "mode":    "subscription",
  "deadband": { "type": "none", "value": 0 }
}
```

### Fast Influx + MQTT, slow Thrift

```jsonc
{
  "node_id": "ns=2;s=ProcessValue",
  "name":    "ProcessValue",
  "polling_interval_ms":          30000,
  "influxdb_polling_interval_ms": 1000,
  "mqtt_polling_interval_ms":     1000
}
```

The loop ticks every 1 s. InfluxDB and MQTT receive 1 sample/s; CSV / SQLite /
Thrift receive 1 sample / 30 s.

### Array of zone temperatures

```jsonc
{
  "node_id": "ns=2;s=PLC.Zones.Temperatures",
  "name":    "ZoneTemp",
  "mode":    "polling",
  "polling_interval_ms": 1000,
  "array_mode": "flatten",
  "array_names": ["Zone1", "Zone2", "Zone3", "Zone4"]
}
```

Written as `poll:Zone1`, `poll:Zone2`, `poll:Zone3`, `poll:Zone4` — four
independent time-series, each with its own value and timestamp.

### Struct with explicit fields

```jsonc
{
  "node_id": "ns=2;s=PLC.Pump1",
  "name":    "Pump1",
  "mode":    "subscription",
  "struct_fields": ["Speed_rpm", "Current_A", "Temperature_C", "Running"]
}
```

Written as `sub:Pump1.Speed_rpm`, `sub:Pump1.Current_A`, `sub:Pump1.Temperature_C`,
`sub:Pump1.Running`.

### Machine state enum

```jsonc
{
  "node_id": "ns=2;s=PLC.Machine.State",
  "name":    "MachineState",
  "mode":    "subscription",
  "enum_map": { "0":"Stopped", "1":"Running", "2":"Fault", "3":"Maintenance" }
}
```

Stored value: `"Running"` instead of `1`.

### Auto-browse a conveyor tag group

```jsonc
{
  "node_id": "ns=2;s=PLC.Conveyor1",
  "name":    "Conveyor1",
  "mode":    "polling",
  "polling_interval_ms": 500,
  "browse_children": true
}
```

At startup discovers e.g. `Conveyor1.Speed`, `Conveyor1.Current`, `Conveyor1.Temp`
— all inheriting the 500 ms polling rate and any deadband/aggregation from
the parent entry.

### Aggregated minute averages

```jsonc
{
  "node_id": "ns=2;s=Power.kW",
  "name":    "PowerAverage",
  "mode":    "subscription",
  "aggregation": {
    "type":              "average",
    "interval":          "minute",
    "align_to_interval": true
  }
}
```

Every sink receives one row per minute. The tag appears as `agg:PowerAverage`
in MQTT / Thrift / CSV.

---

## Pitfalls

1. **`name` collisions.** Two nodes with the same `name` will overwrite each
   other in the cache and in any sink that uses the name as a key. Names must
   be unique across the entire file.
2. **NodeId quoting.** `ns=2;s=Tag.Path` is a single string — the `;` is part
   of the NodeId, not a JSON separator. Quote it in JSON.
3. **`polling_interval_ms` on subscription nodes.** Silently ignored — it only
   applies to polling mode.
4. **Deadband baseline.** First sample after restart is always passed (no
   baseline yet). Filtering only kicks in from the second sample onward.
5. **Aggregation + deadband.** The deadband filter runs first, then the
   aggregator buffers the result. Deadband-filtered samples are not in the
   average.
6. **Restart required.** Edits to `opc_nodes.json` are not hot-reloaded. The
   file is parsed once at process startup.
7. **`influxdb_polling_interval_ms` smaller than the OPC-UA server can keep
   up with** will not actually achieve that rate — the server's own sampling
   interval is the floor.
8. **`array_mode="scalar"` with an array value.** The gateway stores the list as
   a JSON string and logs a warning. Set `array_mode="flatten"` or `"json"` to
   suppress it.
9. **Undecoded struct stored as hex.** If the server does not expose type
   information, asyncua returns a raw `ExtensionObject`. The body is stored as a
   hex string with a warning. Call `client.load_type_definitions()` in
   `connection.py` before the session opens to enable automatic decoding.
10. **Browse results are not cached to disk.** The address space is re-browsed on
    every reconnect, which picks up address-space changes but means the node list
    is not known until the first successful connection. Startup fails gracefully if
    the browse Object node is unreachable — the parent entry is kept as-is.
11. **Multi-server name qualification.** Nodes on servers other than `"default"`
    are stored with a `server_id.` prefix (e.g. `line2.Temperature`). This is
    applied by the connection loop, not the node file. Do not add the prefix
    manually in `name` or you will get double-prefixed keys.

---

## See also

- [`config.json`](config.json) — broker / sink / connection configuration ([CONFIG_README.md](CONFIG_README.md)).
- [`config/models.py`](config/models.py) — authoritative dataclass definitions.
- [`config/loader.py`](config/loader.py) — parsing and merge logic.
- [`clients/opcua/polling.py`](clients/opcua/polling.py) — how `polling_interval_ms` and the per-sink overrides drive the loop.
- [`clients/opcua/subscription.py`](clients/opcua/subscription.py) — subscription path with the same per-sink throttle.

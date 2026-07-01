# Multi-Server OPC-UA Configuration

Two approaches are supported. Both produce one asyncio task per server and fully independent reconnect loops.

---

## Approach A — Single node file, `server_id` per node

All nodes stay in `opc_nodes.json`. Each node that belongs to a non-default server carries a `server_id` field. Best for small deployments (< ~20 nodes per server).

### config.json

Replace the single-server `"opcua": { "server_url": ... }` block with:

```json
"opcua": {
  "servers": {
    "kepware": {
      "server_url": "opc.tcp://192.168.1.10:49320",
      "subscription_ms": 500,
      "session_timeout_ms": 3600000,
      "secure_channel_timeout_ms": 3600000,
      "request_timeout_ms": 10000,
      "keepalive_interval_sec": 30,
      "log_values_to_console": true,
      "security": {
        "mode": "username_cert",
        "username": "OPCUAClient",
        "password": "OPCUAClient2026",
        "policy": "Basic256Sha256",
        "security_mode": "SignAndEncrypt",
        "client_cert": "/opt/client/certs/client.der",
        "client_key":  "/opt/client/certs/client.pem"
      }
    },
    "line2": {
      "server_url": "opc.tcp://192.168.1.20:4840",
      "subscription_ms": 1000,
      "session_timeout_ms": 3600000,
      "secure_channel_timeout_ms": 3600000,
      "request_timeout_ms": 10000,
      "keepalive_interval_sec": 30,
      "log_values_to_console": false,
      "security": {
        "mode": "username",
        "username": "admin",
        "password": "secret"
      }
    },
    "robot": {
      "server_url": "opc.tcp://192.168.1.30:4840",
      "subscription_ms": 200,
      "session_timeout_ms": 3600000,
      "secure_channel_timeout_ms": 3600000,
      "request_timeout_ms": 10000,
      "keepalive_interval_sec": 30,
      "log_values_to_console": false,
      "security": {
        "mode": "none"
      }
    }
  }
}
```

### opc_nodes.json

The `defaults.server_id` sets the fallback for nodes that don't declare one. Nodes on other servers carry an explicit `server_id`.

```json
{
  "defaults": {
    "server_id": "kepware",
    "mode": "polling",
    "polling_interval_ms": 3000,
    "deadband": { "type": "none", "value": 0 },
    "aggregation": { "type": "none" }
  },
  "nodes": [
    { "node_id": "ns=2;s=SIG.SN0001.Temperature01", "name": "i_Temp01" },
    { "node_id": "ns=2;s=SIG.SN0001.Temperature02", "name": "i_Temp02" },
    { "node_id": "ns=2;s=SIG.SN0001.Pressure01",    "name": "i_Pressure01", "mode": "subscription" },

    { "server_id": "line2",
      "node_id": "ns=3;s=Line2.Motor.Speed",         "name": "l2_MotorSpeed",   "polling_interval_ms": 1000 },
    { "server_id": "line2",
      "node_id": "ns=3;s=Line2.Motor.Current",       "name": "l2_MotorCurrent", "polling_interval_ms": 1000 },
    { "server_id": "line2",
      "node_id": "ns=3;s=Line2.Conveyor.Running",    "name": "l2_ConveyorRunning" },

    { "server_id": "robot",
      "node_id": "ns=4;s=Robot.Axis1.Position",      "name": "rb_Axis1Pos", "mode": "subscription" },
    { "server_id": "robot",
      "node_id": "ns=4;s=Robot.Axis2.Position",      "name": "rb_Axis2Pos", "mode": "subscription" },
    { "server_id": "robot",
      "node_id": "ns=4;s=Robot.ProgramActive",       "name": "rb_ProgramActive" }
  ]
}
```

---

## Approach B — Separate node file per server (recommended for large tag lists)

Each server declares a `nodes_file`. No `server_id` needed inside the files — nodes inherit the server from the file they live in. Best when each server has many tags or different default polling intervals.

### config.json

```json
"opcua": {
  "servers": {
    "kepware": {
      "server_url": "opc.tcp://192.168.1.10:49320",
      "nodes_file": "opc_nodes.json",
      "subscription_ms": 500,
      "session_timeout_ms": 3600000,
      "secure_channel_timeout_ms": 3600000,
      "request_timeout_ms": 10000,
      "keepalive_interval_sec": 30,
      "log_values_to_console": true,
      "security": {
        "mode": "username_cert",
        "username": "OPCUAClient",
        "password": "OPCUAClient2026",
        "policy": "Basic256Sha256",
        "security_mode": "SignAndEncrypt",
        "client_cert": "/opt/client/certs/client.der",
        "client_key":  "/opt/client/certs/client.pem"
      }
    },
    "line2": {
      "server_url": "opc.tcp://192.168.1.20:4840",
      "nodes_file": "opc_nodes_line2.json",
      "subscription_ms": 1000,
      "session_timeout_ms": 3600000,
      "secure_channel_timeout_ms": 3600000,
      "request_timeout_ms": 10000,
      "keepalive_interval_sec": 30,
      "log_values_to_console": false,
      "security": {
        "mode": "username",
        "username": "admin",
        "password": "secret"
      }
    },
    "robot": {
      "server_url": "opc.tcp://192.168.1.30:4840",
      "nodes_file": "opc_nodes_robot.json",
      "subscription_ms": 200,
      "session_timeout_ms": 3600000,
      "secure_channel_timeout_ms": 3600000,
      "request_timeout_ms": 10000,
      "keepalive_interval_sec": 30,
      "log_values_to_console": false,
      "security": {
        "mode": "none"
      }
    }
  }
}
```

### opc_nodes.json (kepware)

```json
{
  "defaults": {
    "mode": "polling",
    "polling_interval_ms": 3000,
    "deadband": { "type": "none", "value": 0 },
    "aggregation": { "type": "none" }
  },
  "nodes": [
    { "node_id": "ns=2;s=SIG.SN0001.Temperature01", "name": "i_Temp01" },
    { "node_id": "ns=2;s=SIG.SN0001.Temperature02", "name": "i_Temp02" },
    { "node_id": "ns=2;s=SIG.SN0001.Pressure01",    "name": "i_Pressure01", "mode": "subscription" }
  ]
}
```

### opc_nodes_line2.json

```json
{
  "defaults": {
    "mode": "polling",
    "polling_interval_ms": 1000,
    "deadband": { "type": "none", "value": 0 },
    "aggregation": { "type": "none" }
  },
  "nodes": [
    { "node_id": "ns=3;s=Line2.Motor.Speed",      "name": "l2_MotorSpeed" },
    { "node_id": "ns=3;s=Line2.Motor.Current",    "name": "l2_MotorCurrent" },
    { "node_id": "ns=3;s=Line2.Conveyor.Running", "name": "l2_ConveyorRunning" }
  ]
}
```

### opc_nodes_robot.json

```json
{
  "defaults": {
    "mode": "subscription",
    "polling_interval_ms": 500,
    "deadband": { "type": "none", "value": 0 },
    "aggregation": { "type": "none" }
  },
  "nodes": [
    { "node_id": "ns=4;s=Robot.Axis1.Position", "name": "rb_Axis1Pos" },
    { "node_id": "ns=4;s=Robot.Axis2.Position", "name": "rb_Axis2Pos" },
    { "node_id": "ns=4;s=Robot.ProgramActive",  "name": "rb_ProgramActive" }
  ]
}
```

---

## Tag keys written to sinks

The `server_id` is prepended to tag names for all non-`default` servers.

| Server ID | Example tag key |
|-----------|----------------|
| `kepware` | `poll:i_Temp01`, `sub:i_Pressure01` |
| `line2`   | `poll:line2.l2_MotorSpeed` |
| `robot`   | `sub:robot.rb_Axis1Pos` |

If you name your main server `"default"` instead of `"kepware"`, its tags are written without a prefix — identical to the single-server format. This preserves backward compatibility when migrating from a single-server setup.

---

## Security mode reference

| `mode` | What it does |
|--------|-------------|
| `none` | No authentication, no encryption. Testing only. |
| `username` | Username + password, no channel encryption. |
| `cert` | Certificate-based auth + encrypted channel. |
| `username_cert` | Encrypted channel (cert) + username/password identity. Strongest option. |

Available `policy` values: `Basic256Sha256` (recommended), `Aes128_Sha256_RsaOaep`, `Aes256_Sha256_RsaPss`.

To generate client certificates:

```bash
python3 generate_opcua_certs.py \
    --app-uri  "urn:MyGateway:client" \
    --app-name "IoT Gateway" \
    --org      "My Company" \
    --country  DE \
    --out-dir  ./certs \
    --valid-days 36500
```

Import `certs/client.der` into the OPC-UA server's trusted-client store, then restart the server.

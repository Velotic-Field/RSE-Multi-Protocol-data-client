"""
clients/modbus/connection.py
Modbus TCP polling client built directly on pymodbus AsyncModbusTcpClient.

Tag definitions are loaded from a JSON file (modbus_tags.json).
No third-party tool export is required – edit the JSON directly.

Register address conventions
-----------------------------
  00001 – 09999   Coils              read/write BOOL
  10001 – 19999   Discrete Inputs    read-only  BOOL
  30001 – 39999   Input Registers    read-only  INT / UINT / FLOAT / DINT / DWORD
  40001 – 49999   Holding Registers  read/write INT / UINT / FLOAT / DINT / DWORD

Data types and register count
------------------------------
  BOOL             1 coil / discrete input
  INT   (16-bit)   1 holding / input register  – signed
  UINT  (16-bit)   1 holding / input register  – unsigned
  WORD  (16-bit)   1 holding / input register  – raw unsigned (alias for UINT)
  FLOAT (32-bit)   2 holding / input registers – IEEE 754 single precision
  DINT  (32-bit)   2 holding / input registers – signed
  DWORD (32-bit)   2 holding / input registers – unsigned

Byte / word order for 32-bit types
------------------------------------
  "big"    (default) – most-significant word first  (Modbus standard)
  "little"           – least-significant word first (some non-standard devices)

Polling groups
--------------
Tags are grouped by polling_interval_ms so each interval runs its own
async task, exactly like the Siemens S7 client.

Tag key prefix
--------------
Values are stored as  mb:<tag_name>  to avoid collisions with OPC-UA /
Siemens tag names.
"""

from __future__ import annotations

import asyncio
import json
import logging
import struct
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, TYPE_CHECKING

from config.loader import AppConfig
from config.models import ModbusConfig
from core.metrics import Metrics
from core.utils import format_timestamp

if TYPE_CHECKING:
    from writers.csv_writer import CSVWriter
    from writers.mqtt_publisher import MQTTPublisherWriter
    from writers.database import DatabaseWriter
    from writers.influxdb import InfluxDBWriter
    from writers.thrift import ThriftWriter

try:
    from pymodbus.client import AsyncModbusTcpClient
    from pymodbus.exceptions import ModbusException
    _PYMODBUS_AVAILABLE = True
except ImportError:
    _PYMODBUS_AVAILABLE = False


# ---------------------------------------------------------------------------
# Tag definition (loaded from JSON)
# ---------------------------------------------------------------------------

@dataclass
class ModbusTag:
    """A single Modbus tag as parsed from modbus_tags.json."""
    name: str
    register: int
    data_type: str
    polling_interval_ms: int = 1000
    deadband_type: str = "none"
    deadband_value: float = 0.0
    comment: str = ""

    @property
    def register_count(self) -> int:
        return 2 if self.data_type in ("FLOAT", "DINT", "DWORD") else 1

    @property
    def register_address(self) -> int:
        r = self.register
        if 40001 <= r <= 49999:
            return r - 40001
        elif 30001 <= r <= 39999:
            return r - 30001
        elif 10001 <= r <= 19999:
            return r - 10001
        elif 1 <= r <= 9999:
            return r - 1
        raise ValueError(f"Tag '{self.name}': unrecognised register address {r}")

    @property
    def register_type(self) -> str:
        r = self.register
        if 40001 <= r <= 49999:
            return "holding"
        elif 30001 <= r <= 39999:
            return "input"
        elif 10001 <= r <= 19999:
            return "discrete"
        elif 1 <= r <= 9999:
            return "coil"
        raise ValueError(f"Tag '{self.name}': unrecognised register address {r}")


# ---------------------------------------------------------------------------
# JSON loader
# ---------------------------------------------------------------------------

def load_tags(tags_file: str, default_interval_ms: int = 1000) -> List[ModbusTag]:
    """Load and validate tag definitions from modbus_tags.json."""
    path = Path(tags_file)
    if not path.exists():
        raise FileNotFoundError(
            f"Modbus tags file not found: '{tags_file}'. "
            "Create it or set modbus.enabled = false in config.json."
        )

    data = json.loads(path.read_text(encoding="utf-8"))
    defaults = data.get("defaults", {})
    default_interval = defaults.get("polling_interval_ms", default_interval_ms)
    default_db = defaults.get("deadband", {})

    valid_types = {"BOOL", "INT", "UINT", "WORD", "FLOAT", "DINT", "DWORD"}
    tags: List[ModbusTag] = []

    for raw in data.get("tags", []):
        name = raw.get("name", "").strip()
        if not name:
            raise ValueError("Modbus tag missing required field 'name'")

        data_type = raw.get("data_type", defaults.get("data_type", "INT")).upper()
        if data_type not in valid_types:
            raise ValueError(
                f"Tag '{name}': unknown data_type '{data_type}'. "
                f"Valid: {sorted(valid_types)}"
            )

        register = raw.get("register")
        if register is None:
            raise ValueError(f"Tag '{name}': missing required field 'register'")

        db_cfg = raw.get("deadband", default_db)
        tags.append(ModbusTag(
            name=name,
            register=int(register),
            data_type=data_type,
            polling_interval_ms=int(raw.get("polling_interval_ms", default_interval)),
            deadband_type=db_cfg.get("type", "none"),
            deadband_value=float(db_cfg.get("value", 0.0)),
            comment=raw.get("comment", ""),
        ))

    names = [t.name for t in tags]
    dups = {n for n in names if names.count(n) > 1}
    if dups:
        raise ValueError(f"Duplicate Modbus tag names: {dups}")

    return tags


# ---------------------------------------------------------------------------
# Value decoder
# ---------------------------------------------------------------------------

def decode_registers(registers: List[int], data_type: str, byte_order: str) -> Any:
    """Decode pymodbus register list into a Python scalar."""
    if data_type == "INT":
        v = registers[0]
        return v if v < 0x8000 else v - 0x10000

    elif data_type in ("UINT", "WORD"):
        return registers[0]

    elif data_type == "FLOAT":
        w0, w1 = (registers[1], registers[0]) if byte_order == "little" else (registers[0], registers[1])
        (value,) = struct.unpack(">f", struct.pack(">HH", w0, w1))
        return float(value)

    elif data_type == "DINT":
        w0, w1 = (registers[1], registers[0]) if byte_order == "little" else (registers[0], registers[1])
        (value,) = struct.unpack(">i", struct.pack(">HH", w0, w1))
        return int(value)

    elif data_type == "DWORD":
        w0, w1 = (registers[1], registers[0]) if byte_order == "little" else (registers[0], registers[1])
        (value,) = struct.unpack(">I", struct.pack(">HH", w0, w1))
        return int(value)

    raise ValueError(f"Unsupported data_type: {data_type}")


# ---------------------------------------------------------------------------
# Deadband helper
# ---------------------------------------------------------------------------

def _passes_deadband(tag_key, value, last_values, deadband_type, deadband_value):
    if deadband_type == "none" or not isinstance(value, (int, float)):
        changed = last_values.get(tag_key) != value
        last_values[tag_key] = value
        return changed

    last = last_values.get(tag_key)
    if last is None:
        last_values[tag_key] = value
        return True

    diff = abs(float(value) - float(last))
    if deadband_type == "absolute":
        passes = diff >= deadband_value
    elif deadband_type == "percent":
        ref = abs(float(last)) if last != 0 else 1.0
        passes = (diff / ref * 100.0) >= deadband_value
    else:
        passes = diff != 0

    if passes:
        last_values[tag_key] = value
    return passes


# ---------------------------------------------------------------------------
# Single-interval polling task
# ---------------------------------------------------------------------------

async def _poll_group(
    interval_ms, tags, client_holder, connected_event, shutdown_event,
    byte_order, slave_id,
    csv_writer, db_writer, influx_writer, thrift_writer, mqtt_pub_writer,
    last_values, metrics, logger, log_values,
):
    interval_sec = interval_ms / 1000.0
    logger.info(f"[MB POLL] Group {interval_ms}ms | tags: {[t.name for t in tags]}")

    while not shutdown_event.is_set():
        cycle_start = time.monotonic()

        if not connected_event.is_set():
            await connected_event.wait()
            if shutdown_event.is_set():
                break

        client = client_holder.get("client")
        if client is None:
            await asyncio.sleep(0.2)
            continue

        for tag in tags:
            if shutdown_event.is_set():
                break
            try:
                if tag.register_type in ("coil", "discrete"):
                    if tag.register_type == "coil":
                        rr = await client.read_coils(tag.register_address, count=1, slave=slave_id)
                    else:
                        rr = await client.read_discrete_inputs(tag.register_address, count=1, slave=slave_id)
                    if rr.isError():
                        raise ModbusException(str(rr))
                    value = bool(rr.bits[0])
                else:
                    if tag.register_type == "holding":
                        rr = await client.read_holding_registers(tag.register_address, count=tag.register_count, slave=slave_id)
                    else:
                        rr = await client.read_input_registers(tag.register_address, count=tag.register_count, slave=slave_id)
                    if rr.isError():
                        raise ModbusException(str(rr))
                    value = decode_registers(rr.registers, tag.data_type, byte_order)

                tag_key = f"mb:{tag.name}"
                if not _passes_deadband(tag_key, value, last_values, tag.deadband_type, tag.deadband_value):
                    continue

                if log_values:
                    logger.debug(f"[MB] {tag.name} @ {tag.register} ({tag.data_type}) = {value!r}")

                timestamp = datetime.now(timezone.utc)
                ts_str = format_timestamp(timestamp)
                quality = "Good"
                metrics.record_update(tag_key, value, timestamp)

                # Fan-out: gather instead of sequential awaits, and call the
                # actual writer APIs (not the non-existent write_poll / write).
                storage_tasks = []
                if csv_writer:
                    storage_tasks.append(
                        csv_writer.update_polling(tag_key, tag.name, ts_str, value, quality)
                    )
                if db_writer:
                    storage_tasks.append(
                        db_writer.add(tag.name, value, ts_str, quality)
                    )
                if influx_writer:
                    storage_tasks.append(
                        influx_writer.add(tag.name, value, ts_str, quality, mode="polling")
                    )
                if thrift_writer:
                    storage_tasks.append(
                        thrift_writer.write(tag_key, tag.name, value, ts_str, quality)
                    )
                if mqtt_pub_writer:
                    storage_tasks.append(
                        mqtt_pub_writer.write(tag_key, tag.name, value, ts_str, quality)
                    )
                if storage_tasks:
                    await asyncio.gather(*storage_tasks, return_exceptions=True)

            except asyncio.CancelledError:
                raise
            except Exception as exc:
                metrics.record_error()
                logger.warning(f"[MB] Read error for '{tag.name}': {exc}")
                connected_event.clear()
                break

        elapsed = time.monotonic() - cycle_start
        sleep_time = max(0.0, interval_sec - elapsed)
        try:
            await asyncio.wait_for(shutdown_event.wait(), timeout=sleep_time)
        except asyncio.TimeoutError:
            pass


# ---------------------------------------------------------------------------
# Main connection loop
# ---------------------------------------------------------------------------

async def modbus_connection_loop(
    config: AppConfig,
    csv_writer: Optional["CSVWriter"],
    db_writer: Optional["DatabaseWriter"],
    influx_writer: Optional["InfluxDBWriter"],
    thrift_writer: Optional["ThriftWriter"],
    mqtt_pub_writer: Optional["MQTTPublisherWriter"],
    metrics: Metrics,
    logger: logging.Logger,
    shutdown_event: asyncio.Event,
) -> None:
    """Outer connection-and-reconnect loop for the Modbus TCP client."""
    if not _PYMODBUS_AVAILABLE:
        raise RuntimeError(
            "pymodbus is not installed.\n"
            "Install it with:  pip install pymodbus"
        )

    mb: ModbusConfig = config.modbus
    tags = load_tags(mb.tags_file)
    if not tags:
        logger.warning("[MB] No tags defined in tags file – Modbus client exiting")
        return

    logger.info(
        f"[MB] {len(tags)} tag(s) loaded from '{mb.tags_file}' | "
        f"{mb.host}:{mb.port}  slave={mb.slave_id}  byte_order={mb.byte_order}"
    )

    groups: Dict[int, List[ModbusTag]] = defaultdict(list)
    for tag in tags:
        groups[tag.polling_interval_ms].append(tag)

    connected_event: asyncio.Event = asyncio.Event()
    client_holder: Dict[str, Any] = {"client": None}
    last_values: Dict[str, Any] = {}
    reconnect_delay = mb.initial_reconnect_delay

    poll_tasks = [
        asyncio.create_task(
            _poll_group(
                interval_ms=ms, tags=group,
                client_holder=client_holder,
                connected_event=connected_event,
                shutdown_event=shutdown_event,
                byte_order=mb.byte_order,
                slave_id=mb.slave_id,
                csv_writer=csv_writer, db_writer=db_writer,
                influx_writer=influx_writer, thrift_writer=thrift_writer,
                mqtt_pub_writer=mqtt_pub_writer,
                last_values=last_values,
                metrics=metrics, logger=logger,
                log_values=mb.log_values_to_console,
            ),
            name=f"mb_poll_{ms}ms",
        )
        for ms, group in groups.items()
    ]

    try:
        while not shutdown_event.is_set():
            client_holder["client"] = None
            connected_event.clear()
            client = AsyncModbusTcpClient(mb.host, port=mb.port)
            try:
                if not await client.connect():
                    raise ConnectionError(f"connect() failed for {mb.host}:{mb.port}")

                client_holder["client"] = client
                connected_event.set()
                reconnect_delay = mb.initial_reconnect_delay
                logger.info(f"[MB] Connected ✓  ({mb.host}:{mb.port})")

                while not shutdown_event.is_set():
                    # Use wait_for so shutdown is honoured immediately, not after a 2s sleep
                    try:
                        await asyncio.wait_for(shutdown_event.wait(), timeout=2)
                        break
                    except asyncio.TimeoutError:
                        pass
                    if not connected_event.is_set():
                        logger.warning("[MB] Connection lost (polling error)")
                        break
                    if not client.connected:
                        logger.warning("[MB] Socket disconnected")
                        connected_event.clear()
                        break

            except asyncio.CancelledError:
                raise
            except Exception as exc:
                connected_event.clear()
                client_holder["client"] = None
                if shutdown_event.is_set():
                    break
                logger.error(f"[MB] Connection error: {exc} – retrying in {reconnect_delay:.0f}s")
                metrics.record_error()
            finally:
                client.close()

            if shutdown_event.is_set():
                break

            logger.info(f"[MB] Reconnecting in {reconnect_delay:.0f}s...")
            try:
                await asyncio.wait_for(shutdown_event.wait(), timeout=reconnect_delay)
            except asyncio.TimeoutError:
                pass
            reconnect_delay = min(
                reconnect_delay * mb.reconnect_backoff_multiplier,
                mb.max_reconnect_delay,
            )

    finally:
        shutdown_event.set()
        connected_event.set()
        for t in poll_tasks:
            t.cancel()
        await asyncio.gather(*poll_tasks, return_exceptions=True)
        if client_holder.get("client"):
            client_holder["client"].close()
        logger.info("[MB] Modbus client stopped")

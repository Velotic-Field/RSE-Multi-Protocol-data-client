"""
clients/siemens/connection.py
Siemens S7 Ethernet polling client built on python-snap7.

Key design decisions
--------------------
* snap7 uses blocking ctypes calls – every PLC read is dispatched to a
  thread-pool executor so the asyncio event loop is never blocked.
* Polling is grouped by interval (same as the OPC-UA PollingManager): tags
  with the same polling_interval_ms share one asyncio task.
* Reconnection uses the same exponential backoff pattern as the OPC-UA loop.
* Values are decoded from the raw bytearray using snap7.util helpers and then
  pushed through the same writers (CSV, SQLite, InfluxDB, Thrift).
* Deadband and aggregation re-use the core/ helpers unchanged.

snap7 Area → S7 address mapping
--------------------------------
  Area.DB  db_number  byte_offset            → DB<n>.DB<type><offset>
  Area.MK  db_number=0 byte_offset           → M<offset>.<bit>
  Area.PE  db_number=0 byte_offset           → I<offset>.<bit>  (process inputs)
  Area.PA  db_number=0 byte_offset           → Q<offset>.<bit>  (process outputs)
"""

from __future__ import annotations

import asyncio
import logging
import struct
import time
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, TYPE_CHECKING

from config.loader import AppConfig
from config.models import SiemensNodeConfig
from core.aggregation import AggregationManager
from core.deadband import DeadbandFilter
from core.enums import SiemensArea, SiemensDataType
from core.metrics import Metrics
from core.utils import format_timestamp

if TYPE_CHECKING:
    from writers.csv_writer import CSVWriter
    from writers.mqtt_publisher import MQTTPublisherWriter
    from writers.database import DatabaseWriter
    from writers.influxdb import InfluxDBWriter
    from writers.thrift import ThriftWriter

# Optional import – snap7 is only required when siemens.enabled = true
try:
    import snap7
    from snap7.client import Client as Snap7Client
    from snap7 import util as snap7_util
    from snap7.types import Area as Snap7Area
    _SNAP7_AVAILABLE = True
except ImportError:
    _SNAP7_AVAILABLE = False


# ---------------------------------------------------------------------------
# Area mapping  (SiemensArea enum → snap7.types.Area)
# ---------------------------------------------------------------------------

def _snap7_area(area: SiemensArea) -> Any:
    """Map our SiemensArea enum to the snap7 Area enum value."""
    if not _SNAP7_AVAILABLE:
        raise RuntimeError("snap7 not installed")
    mapping = {
        SiemensArea.DB: Snap7Area.DB,
        SiemensArea.M:  Snap7Area.MK,
        SiemensArea.I:  Snap7Area.PE,
        SiemensArea.Q:  Snap7Area.PA,
    }
    return mapping[area]


# ---------------------------------------------------------------------------
# Raw bytearray → Python value decoder
# ---------------------------------------------------------------------------

def decode_value(raw: bytearray, node: SiemensNodeConfig) -> Any:
    """
    Decode a raw bytearray (as returned by snap7 db_read / read_area)
    into a Python scalar for the given tag data_type.

    The bytearray always starts at byte 0 for offset 0 of the read, so we
    always pass byte_index=0 to the snap7 util functions.
    """
    dt = node.data_type
    if dt == SiemensDataType.BOOL:
        return snap7_util.get_bool(raw, 0, node.bit_offset)
    elif dt == SiemensDataType.BYTE:
        return raw[0]
    elif dt == SiemensDataType.INT:
        return snap7_util.get_int(raw, 0)
    elif dt == SiemensDataType.UINT:
        return snap7_util.get_uint(raw, 0)
    elif dt == SiemensDataType.WORD:
        # WORD = raw unsigned 16-bit; snap7_util.get_word returns a bytearray,
        # so we unpack manually.
        return struct.unpack(">H", bytes(raw[0:2]))[0]
    elif dt == SiemensDataType.DINT:
        return snap7_util.get_dint(raw, 0)
    elif dt == SiemensDataType.DWORD:
        return struct.unpack(">I", bytes(raw[0:4]))[0]
    elif dt == SiemensDataType.REAL:
        return snap7_util.get_real(raw, 0)
    elif dt == SiemensDataType.LREAL:
        return snap7_util.get_lreal(raw, 0)
    else:
        raise ValueError(f"Unsupported data type: {dt}")


# ---------------------------------------------------------------------------
# Blocking PLC read  (runs in executor, NOT on the event loop thread)
# ---------------------------------------------------------------------------

def _blocking_read(client: "Snap7Client", node: SiemensNodeConfig) -> bytearray:
    """
    Perform a synchronous snap7 read for one tag.
    Called via loop.run_in_executor so it does not block asyncio.
    """
    area = _snap7_area(node.area)
    db_num = node.db_number if node.area == SiemensArea.DB else 0
    return client.read_area(area, db_num, node.byte_offset, node.read_size)


# ---------------------------------------------------------------------------
# Single-interval polling task
# ---------------------------------------------------------------------------

async def _poll_group(
    interval_ms: int,
    nodes: List[SiemensNodeConfig],
    client_holder: Dict,          # {"client": Snap7Client | None}
    connected_event: asyncio.Event,
    shutdown_event: asyncio.Event,
    csv_writer: Optional["CSVWriter"],
    db_writer: Optional["DatabaseWriter"],
    influx_writer: Optional["InfluxDBWriter"],
    thrift_writer: Optional["ThriftWriter"],
    mqtt_pub_writer: Optional["MQTTPublisherWriter"],
    deadband_filter: "DeadbandFilter",
    aggregation_manager: "AggregationManager",
    metrics: Metrics,
    logger: logging.Logger,
    log_values: bool,
) -> None:
    """Cyclic polling loop for one interval group of tags."""
    interval_sec = interval_ms / 1000.0
    loop = asyncio.get_running_loop()
    tag_names = [n.name for n in nodes]
    logger.info(
        f"[S7 POLL] Group {interval_ms}ms starting | "
        f"tags: {tag_names}"
    )

    while not shutdown_event.is_set():
        cycle_start = time.monotonic()

        # Wait until connected
        if not connected_event.is_set():
            await connected_event.wait()
            if shutdown_event.is_set():
                break

        client: Optional["Snap7Client"] = client_holder.get("client")
        if client is None:
            await asyncio.sleep(0.5)
            continue

        for node in nodes:
            if shutdown_event.is_set():
                break
            try:
                raw: bytearray = await loop.run_in_executor(
                    None, _blocking_read, client, node
                )
                value = decode_value(raw, node)
                timestamp = datetime.now(timezone.utc)
                ts_str = format_timestamp(timestamp)
                quality = "Good"

                # Deadband filter
                tag_key = f"s7:{node.name}"
                if not deadband_filter.should_pass(tag_key, value):
                    continue

                # Aggregation
                if node.aggregation.type.value != "none":
                    await aggregation_manager.add_value(tag_key, value, timestamp, quality)
                    continue   # aggregated value is written by the aggregation manager

                if log_values:
                    logger.debug(
                        f"[S7] {node.name} ({node.data_type.value}) "
                        f"DB{node.db_number}.{node.byte_offset} = {value}"
                    )

                metrics.record_update(tag_key, value, timestamp)

                # Fan-out to all enabled sinks — gather for concurrency
                storage_tasks = []
                if csv_writer:
                    storage_tasks.append(
                        csv_writer.update_polling(tag_key, node.name, ts_str, value, quality)
                    )
                if db_writer:
                    storage_tasks.append(
                        db_writer.add(node.name, value, ts_str, quality)
                    )
                if influx_writer:
                    storage_tasks.append(
                        influx_writer.add(node.name, value, ts_str, quality, mode="polling")
                    )
                if thrift_writer:
                    storage_tasks.append(
                        thrift_writer.write(tag_key, node.name, value, ts_str, quality)
                    )
                if mqtt_pub_writer:
                    storage_tasks.append(
                        mqtt_pub_writer.write(tag_key, node.name, value, ts_str, quality)
                    )
                if storage_tasks:
                    await asyncio.gather(*storage_tasks, return_exceptions=True)

            except Exception as e:
                metrics.record_error()
                logger.warning(f"[S7 POLL] Read error for '{node.name}': {e}")
                # A snap7 communication error likely means the connection
                # dropped – clear the connected event so the main loop can
                # reconnect.
                connected_event.clear()
                break   # exit inner loop; wait for reconnect

        # Pace to interval
        elapsed = time.monotonic() - cycle_start
        sleep_time = max(0.0, interval_sec - elapsed)
        try:
            await asyncio.wait_for(shutdown_event.wait(), timeout=sleep_time)
        except asyncio.TimeoutError:
            pass


# ---------------------------------------------------------------------------
# Main connection loop
# ---------------------------------------------------------------------------

async def siemens_connection_loop(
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
    """
    Outer connection-and-reconnect loop for the Siemens S7 client.

    Lifecycle
    ---------
    1. Create snap7 Client, set connection params, connect (blocking → executor)
    2. Signal connected_event so polling tasks start reading
    3. Stay alive by checking get_connected() periodically
    4. On disconnect → clear connected_event, exponential backoff, reconnect
    5. On shutdown_event → disconnect and return
    """
    if not _SNAP7_AVAILABLE:
        raise RuntimeError(
            "python-snap7 is not installed. Install it with:\n"
            "    pip install python-snap7\n"
            "and ensure the native snap7 shared library is available."
        )

    s7 = config.siemens
    nodes = config.siemens_nodes
    loop = asyncio.get_running_loop()

    if not nodes:
        logger.warning("[S7] No nodes configured – Siemens client exiting")
        return

    # Group nodes by polling interval
    groups: Dict[int, List[SiemensNodeConfig]] = defaultdict(list)
    for node in nodes:
        groups[node.polling_interval_ms].append(node)

    # Shared state for polling tasks
    connected_event: asyncio.Event = asyncio.Event()
    client_holder: Dict[str, Any] = {"client": None}

    # Deadband + aggregation (re-use core helpers; use tag names as keys)
    # We build fake NodeConfig-compatible objects for DeadbandFilter by wrapping
    # SiemensNodeConfig – both share the same deadband/aggregation field names.
    deadband_filter = DeadbandFilter(nodes, logger)   # type: ignore[arg-type]
    aggregation_manager = AggregationManager(
        nodes, csv_writer, db_writer, influx_writer, thrift_writer, logger  # type: ignore[arg-type]
    )

    # Launch one polling task per interval group
    poll_tasks = [
        asyncio.create_task(
            _poll_group(
                interval_ms=interval_ms,
                nodes=group_nodes,
                client_holder=client_holder,
                connected_event=connected_event,
                shutdown_event=shutdown_event,
                csv_writer=csv_writer,
                db_writer=db_writer,
                influx_writer=influx_writer,
                thrift_writer=thrift_writer,
                mqtt_pub_writer=mqtt_pub_writer,
                deadband_filter=deadband_filter,
                aggregation_manager=aggregation_manager,
                metrics=metrics,
                logger=logger,
                log_values=s7.log_values_to_console,
            ),
            name=f"s7_poll_{interval_ms}ms",
        )
        for interval_ms, group_nodes in groups.items()
    ]

    reconnect_delay = s7.initial_reconnect_delay

    logger.info(
        f"[S7] Connecting to {s7.host}  rack={s7.rack}  slot={s7.slot}  "
        f"port={s7.port}  nodes={len(nodes)}"
    )

    try:
        while not shutdown_event.is_set():
            client: "Snap7Client" = Snap7Client()
            client_holder["client"] = None
            connected_event.clear()

            # --- Connect (blocking) ----------------------------------------
            try:
                await loop.run_in_executor(
                    None,
                    lambda: client.connect(s7.host, s7.rack, s7.slot, s7.port)
                )

                if not client.get_connected():
                    raise ConnectionError("snap7 connect returned but get_connected() is False")

                client_holder["client"] = client
                connected_event.set()
                reconnect_delay = s7.initial_reconnect_delay   # reset on success

                cpu_info = await loop.run_in_executor(None, client.get_cpu_info)
                logger.info(
                    f"[S7] Connected ✓  PLC: {cpu_info.ModuleName.decode(errors='replace').strip()}  "
                    f"({s7.host}:{s7.port})"
                )

            except Exception as exc:
                logger.error(
                    f"[S7] Connection failed: {exc} – retrying in {reconnect_delay:.0f}s"
                )
                metrics.record_error()
                try:
                    await asyncio.wait_for(shutdown_event.wait(), timeout=reconnect_delay)
                except asyncio.TimeoutError:
                    pass
                reconnect_delay = min(
                    reconnect_delay * s7.reconnect_backoff_multiplier,
                    s7.max_reconnect_delay,
                )
                continue

            # --- Stay-alive monitor ----------------------------------------
            while not shutdown_event.is_set():
                try:
                    try:
                        await asyncio.wait_for(shutdown_event.wait(), timeout=5)
                        break   # shutdown signalled during sleep
                    except asyncio.TimeoutError:
                        pass
                    still_ok = await loop.run_in_executor(None, client.get_connected)
                    if not still_ok:
                        raise ConnectionError("PLC reported disconnected")
                except Exception as exc:
                    logger.warning(f"[S7] Connection lost: {exc}")
                    connected_event.clear()
                    client_holder["client"] = None
                    metrics.record_error()
                    break   # fall through to reconnect

            # --- Clean up client -------------------------------------------
            try:
                await loop.run_in_executor(None, client.disconnect)
            except Exception:
                pass

            if shutdown_event.is_set():
                break

            logger.info(
                f"[S7] Reconnecting in {reconnect_delay:.0f}s..."
            )
            try:
                await asyncio.wait_for(shutdown_event.wait(), timeout=reconnect_delay)
            except asyncio.TimeoutError:
                pass
            reconnect_delay = min(
                reconnect_delay * s7.reconnect_backoff_multiplier,
                s7.max_reconnect_delay,
            )

    finally:
        # Signal shutdown to polling tasks
        shutdown_event.set()
        connected_event.set()   # unblock any waiting poll tasks
        for t in poll_tasks:
            t.cancel()
        await asyncio.gather(*poll_tasks, return_exceptions=True)

        # Final disconnect
        if client_holder.get("client"):
            try:
                await loop.run_in_executor(None, client_holder["client"].disconnect)
            except Exception:
                pass

        logger.info("[S7] Siemens client stopped")

"""
templates/PROTOCOL_CLIENT_TEMPLATE.py
══════════════════════════════════════════════════════════════════════════════
Copy this file to  clients/<yourprotocol>/connection.py  and search-replace
every  PROTO  token with your protocol short-name (e.g. mqtt, bacnet, fins).

Checklist – complete all 10 steps before testing
──────────────────────────────────────────────────
□  1. clients/<proto>/connection.py   ← this file, renamed
□  2. clients/<proto>/__init__.py     ← empty file
□  3. config/models.py                ← add PROTOConfig + PROTOTag dataclasses
□  4. config/loader.py                ← add AppConfig.proto field + parsing block
□  5. <proto>_tags.json               ← tag definitions in project root
□  6. app.py                          ← startup log + task + shutdown flush
□  7. config.json                     ← "proto": { "enabled": false, … }
□  8. install.py                      ← add lib to OPTIONAL_PACKAGES dict
□  9. requirements.txt                ← add pip package name
□ 10. python install.py --check       ← verify everything loads

Tag-key prefix convention  (prevents cross-protocol name collisions)
─────────────────────────────────────────────────────────────────────
  OPC-UA subscription : sub.<n>   OPC-UA polling : poll.<n>
  OPC-UA aggregation  : agg.<n>   Siemens S7     : s7:<n>
  Modbus TCP          : mb:<n>    MQTT           : mqtt:<n>
  ← your new protocol → <prefix>:<n>
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, TYPE_CHECKING

from config.loader import AppConfig
from core.metrics import Metrics
from core.utils import format_timestamp

if TYPE_CHECKING:
    from writers.csv_writer import CSVWriter
    from writers.database import DatabaseWriter
    from writers.influxdb import InfluxDBWriter
    from writers.thrift import ThriftWriter


# ─────────────────────────────────────────────────────────────────────────────
# Optional library import
# Guard so the whole app still starts when the lib isn't installed.
# Raise RuntimeError inside the connection loop when enabled=true but missing.
# ─────────────────────────────────────────────────────────────────────────────
try:
    # ── YOUR CODE HERE ────────────────────────────────────────────────────────
    # from somelib import AsyncClient, LibraryException
    # _LIB_AVAILABLE = True
    # ─────────────────────────────────────────────────────────────────────────
    _LIB_AVAILABLE = False   # ← remove once you add the real import above
except ImportError:
    _LIB_AVAILABLE = False


# ─────────────────────────────────────────────────────────────────────────────
# Tag definition  (loaded from JSON at runtime)
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class PROTOTag:
    """
    One data-point sourced from the external system.

    Required fields (keep these in every protocol):
        name                – human-readable; becomes the tag-key suffix
        polling_interval_ms – 0 = purely event-driven / subscribe mode
        deadband_type       – "none" | "absolute" | "percent"
        deadband_value      – threshold magnitude

    Add your protocol address fields below:
    """
    name: str
    # ── YOUR CODE HERE ────────────────────────────────────────────────────────
    # topic:    str   = ""    # MQTT
    # address:  str   = ""    # BACnet / FINS
    # register: int   = 0     # Modbus-style
    # ─────────────────────────────────────────────────────────────────────────
    polling_interval_ms: int = 1000
    deadband_type: str = "none"
    deadband_value: float = 0.0
    comment: str = ""


# ─────────────────────────────────────────────────────────────────────────────
# Tag file loader
# ─────────────────────────────────────────────────────────────────────────────

def load_tags(tags_file: str) -> List[PROTOTag]:
    """
    Parse the JSON tag file for this protocol.

    Expected schema (follow modbus_tags.json as a model):

        {
          "defaults": {
            "polling_interval_ms": 1000,
            "deadband": { "type": "none", "value": 0.0 }
          },
          "tags": [
            {
              "name": "Temperature",
              "polling_interval_ms": 500,
              "deadband": { "type": "absolute", "value": 0.5 },
              "comment": "optional free-text"
            }
          ]
        }
    """
    path = Path(tags_file)
    if not path.exists():
        raise FileNotFoundError(
            f"Tag file not found: '{tags_file}'. "
            "Create it or set <proto>.enabled = false in config.json."
        )

    data = json.loads(path.read_text(encoding="utf-8"))
    defaults     = data.get("defaults", {})
    default_ms   = defaults.get("polling_interval_ms", 1000)
    default_db   = defaults.get("deadband", {})

    tags: List[PROTOTag] = []
    for raw in data.get("tags", []):
        name = raw.get("name", "").strip()
        if not name:
            raise ValueError("Tag entry is missing the required 'name' field")
        db = raw.get("deadband", default_db)
        tags.append(PROTOTag(
            name=name,
            # ── YOUR CODE HERE ────────────────────────────────────────────────
            # topic   = raw.get("topic",   ""),
            # address = raw.get("address", ""),
            # ─────────────────────────────────────────────────────────────────
            polling_interval_ms=int(raw.get("polling_interval_ms", default_ms)),
            deadband_type=db.get("type", "none"),
            deadband_value=float(db.get("value", 0.0)),
            comment=raw.get("comment", ""),
        ))

    names = [t.name for t in tags]
    dups  = {n for n in names if names.count(n) > 1}
    if dups:
        raise ValueError(f"Duplicate tag names: {dups}")
    return tags


# ─────────────────────────────────────────────────────────────────────────────
# Deadband filter  ── copy verbatim, do not modify ──
# ─────────────────────────────────────────────────────────────────────────────

def _passes_deadband(
    tag_key: str,
    value: Any,
    last_values: Dict[str, Any],
    deadband_type: str,
    deadband_value: float,
) -> bool:
    """Return True when the value has changed enough to be forwarded."""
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
        ref    = abs(float(last)) if last != 0 else 1.0
        passes = (diff / ref * 100.0) >= deadband_value
    else:
        passes = diff != 0
    if passes:
        last_values[tag_key] = value
    return passes


# ─────────────────────────────────────────────────────────────────────────────
# Single-interval polling task
#
# Use this pattern for POLLED protocols (you call read() on a timer).
# For EVENT-DRIVEN protocols (callbacks / pub-sub) skip this function and
# put value dispatch directly in the connection loop below.
# ─────────────────────────────────────────────────────────────────────────────

async def _poll_group(
    interval_ms: int,
    tags: List[PROTOTag],
    client_holder: Dict[str, Any],    # {"client": <live_client | None>}
    connected_event: asyncio.Event,   # set = connected, cleared = reconnecting
    shutdown_event: asyncio.Event,
    # ── YOUR PROTOCOL-SPECIFIC PARAMS ─────────────────────────────────────────
    # e.g.  unit_id: int,  byte_order: str
    # ─────────────────────────────────────────────────────────────────────────
    csv_writer:    Optional["CSVWriter"],
    db_writer:     Optional["DatabaseWriter"],
    influx_writer: Optional["InfluxDBWriter"],
    thrift_writer: Optional["ThriftWriter"],
    last_values:   Dict[str, Any],
    metrics:       Metrics,
    logger:        logging.Logger,
    log_values:    bool,
) -> None:
    """
    Poll one group of tags at a fixed interval until shutdown.
    Each distinct polling_interval_ms gets its own task so fast and slow
    tags never block each other.
    """
    interval_sec = interval_ms / 1000.0
    logger.info(f"[PROTO POLL] Group {interval_ms}ms | {[t.name for t in tags]}")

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
                # ── YOUR CODE HERE: read one value ────────────────────────────
                # value = await client.read(tag.address)
                value = None   # ← replace this line
                # ─────────────────────────────────────────────────────────────

                tag_key = f"PROTO:{tag.name}"   # ← replace PROTO with your prefix
                if not _passes_deadband(tag_key, value, last_values,
                                        tag.deadband_type, tag.deadband_value):
                    continue

                if log_values:
                    logger.debug(f"[PROTO] {tag.name} = {value!r}")

                metrics.total_updates += 1
                timestamp = datetime.now(timezone.utc)
                ts_str    = format_timestamp(timestamp)
                quality   = "Good"

                # ── Sink fan-out ── do not add await inside append() ──────────
                storage_tasks = []
                if csv_writer:
                    storage_tasks.append(
                        csv_writer.write_poll(tag_key, tag.name, value, ts_str, quality)
                    )
                if db_writer:
                    storage_tasks.append(
                        db_writer.write(tag_key, tag.name, value, ts_str, quality)
                    )
                if influx_writer:
                    storage_tasks.append(
                        influx_writer.write(
                            tag_key, tag.name, value, timestamp, quality,
                            tags={"source": "PROTO"},   # ← replace PROTO
                        )
                    )
                if thrift_writer:
                    storage_tasks.append(
                        thrift_writer.write(tag_key, tag.name, value, ts_str)
                    )
                if storage_tasks:
                    await asyncio.gather(*storage_tasks, return_exceptions=True)
                # ─────────────────────────────────────────────────────────────

            except asyncio.CancelledError:
                raise
            except Exception as exc:
                metrics.errors_last_hour += 1
                logger.warning(f"[PROTO] Read error '{tag.name}': {exc}")
                connected_event.clear()   # signal outer loop to reconnect
                break

        elapsed = time.monotonic() - cycle_start
        try:
            await asyncio.wait_for(
                shutdown_event.wait(), timeout=max(0.0, interval_sec - elapsed)
            )
        except asyncio.TimeoutError:
            pass


# ─────────────────────────────────────────────────────────────────────────────
# Main connection loop  ──  the only function called from app.py
# ─────────────────────────────────────────────────────────────────────────────

async def PROTO_connection_loop(           # ← rename to <proto>_connection_loop
    config: AppConfig,
    csv_writer:    Optional["CSVWriter"],
    db_writer:     Optional["DatabaseWriter"],
    influx_writer: Optional["InfluxDBWriter"],
    thrift_writer: Optional["ThriftWriter"],
    metrics:       Metrics,
    logger:        logging.Logger,
    shutdown_event: asyncio.Event,
) -> None:
    """
    Outer connect-and-reconnect loop with exponential back-off.
    Polling tasks are spawned once at startup and pause on connected_event
    between reconnect cycles – no tasks are ever recreated.
    """
    if not _LIB_AVAILABLE:
        raise RuntimeError(
            # ── YOUR CODE HERE ────────────────────────────────────────────────
            "<Library> is not installed.\n"
            "Run:  pip install <your-pip-package>"
            # ─────────────────────────────────────────────────────────────────
        )

    # ── Pull protocol config from AppConfig ───────────────────────────────────
    # Add  proto: PROTOConfig  to AppConfig in loader.py, then uncomment:
    # proto_cfg = config.proto
    proto_cfg = None   # ← remove this line once wired
    # ─────────────────────────────────────────────────────────────────────────

    tags = load_tags(proto_cfg.tags_file)
    if not tags:
        logger.warning("[PROTO] No tags defined – client exiting")
        return

    logger.info(
        f"[PROTO] {len(tags)} tag(s) loaded | "
        # ── YOUR CODE HERE: log connection target ─────────────────────────────
        f"host={proto_cfg.host}:{proto_cfg.port}"
        # ─────────────────────────────────────────────────────────────────────
    )

    # Group by polling interval (skip for purely event-driven protocols)
    groups: Dict[int, List[PROTOTag]] = defaultdict(list)
    for tag in tags:
        groups[tag.polling_interval_ms].append(tag)

    connected_event: asyncio.Event   = asyncio.Event()
    client_holder:   Dict[str, Any]  = {"client": None}
    last_values:     Dict[str, Any]  = {}
    reconnect_delay = proto_cfg.initial_reconnect_delay

    # Spawn polling tasks once; they block on connected_event between cycles
    poll_tasks = [
        asyncio.create_task(
            _poll_group(
                interval_ms=ms, tags=group,
                client_holder=client_holder,
                connected_event=connected_event,
                shutdown_event=shutdown_event,
                csv_writer=csv_writer, db_writer=db_writer,
                influx_writer=influx_writer, thrift_writer=thrift_writer,
                last_values=last_values,
                metrics=metrics, logger=logger,
                log_values=proto_cfg.log_values_to_console,
            ),
            name=f"PROTO_poll_{ms}ms",   # ← replace PROTO
        )
        for ms, group in groups.items()
    ]

    client = None
    try:
        while not shutdown_event.is_set():
            client_holder["client"] = None
            connected_event.clear()
            client = None

            try:
                # ── YOUR CODE HERE: create and open the connection ────────────
                # client = YourAsyncClient(proto_cfg.host, port=proto_cfg.port)
                # await client.connect()
                # ─────────────────────────────────────────────────────────────

                client_holder["client"] = client
                connected_event.set()
                reconnect_delay = proto_cfg.initial_reconnect_delay   # reset
                logger.info(
                    f"[PROTO] Connected ✓  "
                    # ── YOUR CODE HERE: connection detail ─────────────────────
                    f"({proto_cfg.host}:{proto_cfg.port})"
                )

                # Keep-alive inner loop: stay here while the link is healthy
                while not shutdown_event.is_set():
                    await asyncio.sleep(2)
                    if not connected_event.is_set():
                        logger.warning("[PROTO] Connection lost (polling task reported error)")
                        break
                    # ── YOUR CODE HERE: optional heartbeat / liveness check ───
                    # if not client.is_connected():
                    #     connected_event.clear(); break
                    # ─────────────────────────────────────────────────────────

            except asyncio.CancelledError:
                raise
            except Exception as exc:
                connected_event.clear()
                client_holder["client"] = None
                if shutdown_event.is_set():
                    break
                logger.error(
                    f"[PROTO] Connection error: {exc} – "
                    f"retrying in {reconnect_delay:.0f}s"
                )
                metrics.errors_last_hour += 1
            finally:
                # ── YOUR CODE HERE: always disconnect cleanly ─────────────────
                # if client:
                #     await client.disconnect()
                pass
                # ─────────────────────────────────────────────────────────────

            if shutdown_event.is_set():
                break

            logger.info(f"[PROTO] Reconnecting in {reconnect_delay:.0f}s …")
            try:
                await asyncio.wait_for(shutdown_event.wait(), timeout=reconnect_delay)
            except asyncio.TimeoutError:
                pass
            reconnect_delay = min(
                reconnect_delay * proto_cfg.reconnect_backoff_multiplier,
                proto_cfg.max_reconnect_delay,
            )

    finally:
        shutdown_event.set()
        connected_event.set()   # unblock any waiting poll tasks
        for t in poll_tasks:
            t.cancel()
        await asyncio.gather(*poll_tasks, return_exceptions=True)
        # ── YOUR CODE HERE: final resource cleanup ────────────────────────────
        # if client_holder.get("client"):
        #     await client_holder["client"].disconnect()
        # ─────────────────────────────────────────────────────────────────────
        logger.info("[PROTO] Client stopped")

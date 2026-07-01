"""
clients/mqtt/connection.py
══════════════════════════════════════════════════════════════════════════════
MQTT subscriber client built on aiomqtt (asyncio-native, wraps paho-mqtt v2).

How it works
────────────
Unlike Modbus / Siemens (which poll), MQTT is event-driven: the broker pushes
messages to us whenever a retained value changes or a device publishes.

For each tag the user configures a `topic` to subscribe to.  When a message
arrives on that topic the handler checks the deadband and fans the value out
to all enabled sinks (CSV, SQLite, InfluxDB, Thrift).

The outer connection loop handles reconnects with exponential back-off.
aiomqtt automatically re-subscribes to all topics after a reconnect.

Install
───────
    pip install aiomqtt          # requires paho-mqtt >= 2.0 under the hood

Tag key prefix: mqtt:<name>
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, TYPE_CHECKING

from config.loader import AppConfig
from config.models import MQTTConfig
from core.metrics import Metrics
from core.utils import format_timestamp, resolve_mqtt_protocol

if TYPE_CHECKING:
    from writers.csv_writer import CSVWriter
    from writers.database import DatabaseWriter
    from writers.influxdb import InfluxDBWriter
    from writers.thrift import ThriftWriter
    from writers.mqtt_publisher import MQTTPublisherWriter

try:
    import aiomqtt
    _AIOMQTT_AVAILABLE = True
except ImportError:
    _AIOMQTT_AVAILABLE = False


# ─────────────────────────────────────────────────────────────────────────────
# Tag definition
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class MQTTTag:
    """
    One MQTT subscription mapped to a named data point.

    topic       – MQTT topic filter, e.g. "factory/line1/+/temperature"
                  Wildcards:  +  matches one level,  #  matches the rest
    data_type   – how to interpret the payload string:
                  "float" | "int" | "bool" | "string"
    """
    name:               str
    topic:              str
    data_type:          str  = "float"
    deadband_type:      str  = "none"
    deadband_value:     float = 0.0
    comment:            str  = ""


# ─────────────────────────────────────────────────────────────────────────────
# Tag file loader
# ─────────────────────────────────────────────────────────────────────────────

def load_tags(tags_file: str) -> List[MQTTTag]:
    """
    Load MQTT subscriptions from mqtt_tags.json.

    Example file:
    {
      "defaults": {
        "data_type": "float",
        "deadband": { "type": "none", "value": 0.0 }
      },
      "tags": [
        {
          "name":  "Tank_Temperature",
          "topic": "factory/tank1/temperature",
          "data_type": "float",
          "deadband": { "type": "absolute", "value": 0.5 },
          "comment": "PT100 sensor on tank 1"
        },
        {
          "name":  "Pump_Running",
          "topic": "factory/pump1/status",
          "data_type": "bool"
        }
      ]
    }
    """
    path = Path(tags_file)
    if not path.exists():
        raise FileNotFoundError(
            f"MQTT tags file not found: '{tags_file}'. "
            "Create it or set mqtt.enabled = false in config.json."
        )

    data     = json.loads(path.read_text(encoding="utf-8"))
    defaults = data.get("defaults", {})
    default_dt = defaults.get("data_type", "float")
    default_db = defaults.get("deadband", {})

    valid_types = {"float", "int", "bool", "string"}
    tags: List[MQTTTag] = []

    for raw in data.get("tags", []):
        name = raw.get("name", "").strip()
        if not name:
            raise ValueError("MQTT tag missing required field 'name'")
        topic = raw.get("topic", "").strip()
        if not topic:
            raise ValueError(f"MQTT tag '{name}' missing required field 'topic'")
        dt = raw.get("data_type", default_dt).lower()
        if dt not in valid_types:
            raise ValueError(
                f"MQTT tag '{name}': unknown data_type '{dt}'. "
                f"Valid: {sorted(valid_types)}"
            )
        db = raw.get("deadband", default_db)
        tags.append(MQTTTag(
            name=name,
            topic=topic,
            data_type=dt,
            deadband_type=db.get("type", "none"),
            deadband_value=float(db.get("value", 0.0)),
            comment=raw.get("comment", ""),
        ))

    names = [t.name for t in tags]
    dups  = {n for n in names if names.count(n) > 1}
    if dups:
        raise ValueError(f"Duplicate MQTT tag names: {dups}")
    return tags


# ─────────────────────────────────────────────────────────────────────────────
# Payload decoder
# ─────────────────────────────────────────────────────────────────────────────

def _decode_payload(raw: bytes, data_type: str, tag_name: str, logger: logging.Logger) -> Any:
    """Convert raw MQTT bytes to a Python scalar."""
    text = raw.decode("utf-8", errors="replace").strip()
    try:
        if data_type == "float":
            return float(text)
        elif data_type == "int":
            return int(float(text))    # handles "42.0" → 42
        elif data_type == "bool":
            return text.lower() in ("1", "true", "on", "yes")
        else:
            return text
    except (ValueError, TypeError) as exc:
        logger.warning(f"[MQTT] '{tag_name}': could not decode '{text}' as {data_type}: {exc}")
        return None


# ─────────────────────────────────────────────────────────────────────────────
# Deadband filter  ── copy verbatim ──
# ─────────────────────────────────────────────────────────────────────────────

def _passes_deadband(
    tag_key:       str,
    value:         Any,
    last_values:   Dict[str, Any],
    deadband_type: str,
    deadband_value: float,
) -> bool:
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
# Sink fan-out helper
# ─────────────────────────────────────────────────────────────────────────────

async def _dispatch(
    tag_key:      str,
    name:         str,
    value:        Any,
    timestamp:    datetime,
    ts_str:       str,
    quality:      str,
    csv_writer:   Optional["CSVWriter"],
    db_writer:    Optional["DatabaseWriter"],
    influx_writer: Optional["InfluxDBWriter"],
    thrift_writer: Optional["ThriftWriter"],
    mqtt_pub_writer: Optional["MQTTPublisherWriter"],
) -> None:
    """Fan a value out to all enabled sinks in parallel."""
    storage_tasks = []
    if csv_writer:
        storage_tasks.append(
            csv_writer.update_polling(tag_key, name, ts_str, value, quality)
        )
    if db_writer:
        storage_tasks.append(
            db_writer.add(name, value, ts_str, quality)
        )
    if influx_writer:
        storage_tasks.append(
            influx_writer.add(name, value, ts_str, quality, mode="polling")
        )
    if thrift_writer:
        storage_tasks.append(
            thrift_writer.write(tag_key, name, value, ts_str, quality)
        )
    if mqtt_pub_writer:
        storage_tasks.append(
            mqtt_pub_writer.write(tag_key, name, value, ts_str, quality)
        )
    if storage_tasks:
        await asyncio.gather(*storage_tasks, return_exceptions=True)


# ─────────────────────────────────────────────────────────────────────────────
# Main connection loop
# ─────────────────────────────────────────────────────────────────────────────

async def mqtt_connection_loop(
    config:        AppConfig,
    csv_writer:    Optional["CSVWriter"],
    db_writer:     Optional["DatabaseWriter"],
    influx_writer: Optional["InfluxDBWriter"],
    thrift_writer: Optional["ThriftWriter"],
    mqtt_pub_writer: Optional["MQTTPublisherWriter"],
    metrics:       Metrics,
    logger:        logging.Logger,
    shutdown_event: asyncio.Event,
) -> None:
    """
    Connect to the MQTT broker, subscribe to all configured topics, and
    dispatch incoming messages to the sinks.  Reconnects with exponential
    back-off on any connection error.
    """
    if not _AIOMQTT_AVAILABLE:
        raise RuntimeError(
            "aiomqtt is not installed.\n"
            "Run:  pip install aiomqtt"
        )

    mqtt_cfg: MQTTConfig = config.mqtt
    tags = load_tags(mqtt_cfg.tags_file)
    if not tags:
        logger.warning("[MQTT] No tags defined – client exiting")
        return

    # Build topic → [tag] index (one topic can feed multiple tags).
    # Split into two tables for hot-path performance:
    #   exact_index: topic string → tags  (O(1) dict lookup, no scan)
    #   wildcard_patterns: pre-split filter → tags (avoid str.split per message)
    # Without this split, every incoming MQTT message scans all tags and calls
    # str.split() on every filter — wasteful at high throughput.
    topic_index: Dict[str, List[MQTTTag]] = {}
    exact_index: Dict[str, List[MQTTTag]] = {}
    wildcard_patterns: List[tuple] = []   # (split_parts, tags)
    for tag in tags:
        topic_index.setdefault(tag.topic, []).append(tag)
    for topic_filter, tag_list in topic_index.items():
        if "+" in topic_filter or "#" in topic_filter:
            wildcard_patterns.append((topic_filter.split("/"), tag_list))
        else:
            exact_index[topic_filter] = tag_list

    logger.info(
        f"[MQTT] {len(tags)} tag(s) | broker {mqtt_cfg.host}:{mqtt_cfg.port} "
        f"| {len(topic_index)} unique topic(s)"
    )

    last_values:    Dict[str, Any] = {}
    reconnect_delay = mqtt_cfg.initial_reconnect_delay

    try:
        protocol = resolve_mqtt_protocol(mqtt_cfg.protocol_version)
    except ValueError as exc:
        logger.error(f"[MQTT] {exc} – falling back to 3.1.1")
        protocol = resolve_mqtt_protocol("3.1.1")
    logger.info(f"[MQTT] Using MQTT protocol version {mqtt_cfg.protocol_version}")

    while not shutdown_event.is_set():
        try:
            # Build TLS context if configured
            tls_context = None
            if mqtt_cfg.tls_enabled:
                import ssl
                tls_context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
                tls_context.minimum_version = ssl.TLSVersion.TLSv1_2
                tls_context.check_hostname  = False
                if mqtt_cfg.ca_cert:
                    tls_context.verify_mode = ssl.CERT_REQUIRED
                    tls_context.load_verify_locations(mqtt_cfg.ca_cert)
                else:
                    tls_context.verify_mode = ssl.CERT_NONE
                if mqtt_cfg.client_cert and mqtt_cfg.client_key:
                    tls_context.load_cert_chain(
                        certfile=mqtt_cfg.client_cert,
                        keyfile=mqtt_cfg.client_key,
                    )

            async with aiomqtt.Client(
                hostname=mqtt_cfg.host,
                port=mqtt_cfg.port,
                username=mqtt_cfg.username or None,
                password=mqtt_cfg.password or None,
                tls_context=tls_context,
                timeout=mqtt_cfg.timeout_seconds,
                keepalive=mqtt_cfg.keepalive_seconds,
                identifier=mqtt_cfg.client_id or None,
                protocol=protocol,
            ) as client:

                # Subscribe to all topics
                for topic in topic_index:
                    await client.subscribe(topic, qos=mqtt_cfg.qos)
                    logger.debug(f"[MQTT] Subscribed: {topic}")

                reconnect_delay = mqtt_cfg.initial_reconnect_delay
                logger.info(
                    f"[MQTT] Connected ✓  {mqtt_cfg.host}:{mqtt_cfg.port} "
                    f"| {len(topic_index)} subscription(s)"
                )

                # Message loop
                async with client.messages() as messages:
                    async for msg in messages:
                        if shutdown_event.is_set():
                            break

                        topic_str = str(msg.topic)
                        # Fast path: exact match (O(1))
                        matched_tags = exact_index.get(topic_str, [])
                        if wildcard_patterns:
                            # Wildcard fallback: split once, then walk patterns
                            topic_parts = topic_str.split("/")
                            for filter_parts, tag_list in wildcard_patterns:
                                if _topic_parts_match(filter_parts, topic_parts):
                                    if matched_tags is exact_index.get(topic_str, []):
                                        matched_tags = list(matched_tags)
                                    matched_tags.extend(tag_list)

                        for tag in matched_tags:
                            value = _decode_payload(
                                msg.payload, tag.data_type, tag.name, logger
                            )
                            if value is None:
                                continue

                            tag_key = f"mqtt:{tag.name}"
                            if not _passes_deadband(
                                tag_key, value, last_values,
                                tag.deadband_type, tag.deadband_value
                            ):
                                continue

                            if mqtt_cfg.log_values_to_console:
                                logger.debug(
                                    f"[MQTT] {tag.name} = {value!r}  "
                                    f"(topic={msg.topic})"
                                )

                            timestamp = datetime.now(timezone.utc)
                            ts_str    = format_timestamp(timestamp)
                            metrics.record_update(tag_key, value, timestamp)

                            await _dispatch(
                                tag_key=tag_key, name=tag.name,
                                value=value, timestamp=timestamp,
                                ts_str=ts_str, quality="Good",
                                csv_writer=csv_writer,
                                db_writer=db_writer,
                                influx_writer=influx_writer,
                                thrift_writer=thrift_writer,
                                mqtt_pub_writer=mqtt_pub_writer,
                            )

        except asyncio.CancelledError:
            break
        except Exception as exc:
            if shutdown_event.is_set():
                break
            logger.error(
                f"[MQTT] Connection error: {exc} – "
                f"retrying in {reconnect_delay:.0f}s"
            )
            metrics.record_error()
            try:
                await asyncio.wait_for(shutdown_event.wait(), timeout=reconnect_delay)
            except asyncio.TimeoutError:
                pass
            reconnect_delay = min(
                reconnect_delay * mqtt_cfg.reconnect_backoff_multiplier,
                mqtt_cfg.max_reconnect_delay,
            )

    logger.info("[MQTT] Client stopped")


# ─────────────────────────────────────────────────────────────────────────────
# MQTT wildcard topic matcher
# ─────────────────────────────────────────────────────────────────────────────

def _topic_matches(filter_: str, topic: str) -> bool:
    """
    Return True if `topic` matches the MQTT topic filter `filter_`.
    Handles '+' (single level) and '#' (multi-level) wildcards.
    """
    return _topic_parts_match(filter_.split("/"), topic.split("/"))


def _topic_parts_match(filter_parts: List[str], topic_parts: List[str]) -> bool:
    """Pre-split variant of _topic_matches — used in the MQTT hot loop
    where filters are split once at startup and topics are split once per
    message, avoiding repeated string operations on every comparison."""
    for i, fp in enumerate(filter_parts):
        if fp == "#":
            return True
        if i >= len(topic_parts):
            return False
        if fp != "+" and fp != topic_parts[i]:
            return False
    return len(filter_parts) == len(topic_parts)

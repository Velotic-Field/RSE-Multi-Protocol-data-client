"""
writers/mqtt_publisher.py
─────────────────────────────────────────────────────────────────────────────
MQTT publisher sink. Forwards every value received from any protocol client
to a configurable MQTT broker, using a per-tag topic template and a JSON or
raw payload.

Topic template
──────────────
The destination topic for each tag is rendered from `topic_template` using:
  {source}   — sub | poll | agg | s7 | mb | mqtt
  {name}     — bare tag name
  {tag_key}  — full key as stored ("s7:Tank_Level", "sub:Temperature", …)

Default template:  "plc/{source}/{name}"

Payload format
──────────────
  "json" — {"name", "value", "timestamp", "quality", "source"}
  "raw"  — just the stringified value (e.g. b"23.4")

Loop guard
──────────
If the source MQTT subscriber and this publisher target the same broker, keep
their topic spaces disjoint (e.g. subscribe under "plant/in/#" and publish
under "plant/out/...") to avoid feedback loops.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections import deque
from typing import Any, Dict, Optional

from config.models import MQTTPublisherConfig
from core.metrics import Metrics
from core.utils import resolve_mqtt_protocol


_OPCUA_MODE_TO_SOURCE = {
    "subscription": "sub",
    "polling":      "poll",
    "aggregation":  "agg",
}


class MQTTPublisherWriter:
    """Async batched MQTT publisher with broker reconnect."""

    def __init__(
        self,
        config: MQTTPublisherConfig,
        metrics: Metrics,
        logger: logging.Logger,
    ) -> None:
        self.config  = config
        self.metrics = metrics
        self.logger  = logger.getChild("mqtt_pub")

        self._queue: deque = deque(maxlen=config.max_queue_size)
        self._lock  = asyncio.Lock()
        self._backpressure_warned = False

        # aiomqtt.Client is an async context manager; we manage its lifecycle
        # manually so the connection survives across many flush() calls.
        self._client_ctx = None
        self._connected  = False
        self._reconnect_delay = config.initial_reconnect_delay
        self._protocol = None    # resolved in initialize()

        self._total_writes = 0
        self._total_errors = 0

    # ─────────────────────────────────────────────────────────────────────
    # Lifecycle
    # ─────────────────────────────────────────────────────────────────────

    async def initialize(self) -> None:
        """Verify the dependency is available; defer connect to first flush."""
        try:
            import aiomqtt   # noqa: F401
        except ImportError:
            raise ImportError(
                "aiomqtt not installed. Install with: pip install aiomqtt"
            )
        # Validate the protocol version up-front so an unknown value fails
        # at startup, not on first publish.
        try:
            self._protocol = resolve_mqtt_protocol(self.config.protocol_version)
        except ValueError as exc:
            self.logger.error(f"[MQTT-PUB] {exc} – falling back to 3.1.1")
            self._protocol = resolve_mqtt_protocol("3.1.1")
        self.logger.info(
            f"[MQTT-PUB] Configured: {self.config.host}:{self.config.port} "
            f"| MQTTv{self.config.protocol_version} "
            f"| template='{self.config.topic_template}' "
            f"| format={self.config.payload_format} "
            f"| qos={self.config.qos} retain={self.config.retain}"
        )

    async def _connect(self) -> bool:
        import aiomqtt

        tls_context = None
        if self.config.tls_enabled:
            import ssl
            tls_context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            tls_context.minimum_version = ssl.TLSVersion.TLSv1_2
            tls_context.check_hostname = False
            if self.config.ca_cert:
                tls_context.verify_mode = ssl.CERT_REQUIRED
                tls_context.load_verify_locations(self.config.ca_cert)
            else:
                tls_context.verify_mode = ssl.CERT_NONE
            if self.config.client_cert and self.config.client_key:
                tls_context.load_cert_chain(
                    certfile=self.config.client_cert,
                    keyfile=self.config.client_key,
                )

        try:
            ctx = aiomqtt.Client(
                hostname=self.config.host,
                port=self.config.port,
                username=self.config.username or None,
                password=self.config.password or None,
                tls_context=tls_context,
                timeout=self.config.timeout_seconds,
                keepalive=self.config.keepalive_seconds,
                identifier=self.config.client_id or None,
                protocol=self._protocol,
            )
            await ctx.__aenter__()
            self._client_ctx = ctx
            self._connected = True
            self._reconnect_delay = self.config.initial_reconnect_delay
            self.logger.info(
                f"[MQTT-PUB] Connected ✓ {self.config.host}:{self.config.port}"
            )
            return True
        except Exception as exc:
            self.logger.error(
                f"[MQTT-PUB] Connect failed: {exc} – "
                f"next attempt after {self._reconnect_delay:.0f}s of queued data"
            )
            self._connected = False
            self._client_ctx = None
            return False

    async def _disconnect(self) -> None:
        if self._client_ctx is not None:
            try:
                await self._client_ctx.__aexit__(None, None, None)
            except Exception as exc:
                self.logger.debug(f"[MQTT-PUB] Disconnect error (ignored): {exc}")
        self._client_ctx = None
        self._connected = False

    async def close(self) -> None:
        await self._disconnect()
        self.logger.info("[MQTT-PUB] Closed")

    # ─────────────────────────────────────────────────────────────────────
    # Data ingestion
    # ─────────────────────────────────────────────────────────────────────

    async def write(
        self,
        tag_key: str,
        name: str,
        value: Any,
        ts_str: str,
        quality: str = "Good",
    ) -> bool:
        """Entry point used by Siemens / Modbus / MQTT-source clients."""
        source = tag_key.split(":", 1)[0] if ":" in tag_key else "unknown"
        return await self._enqueue(source, name, tag_key, value, ts_str, quality)

    async def add(
        self,
        name: str,
        value: Any,
        ts_str: str,
        quality: str,
        mode: str = "subscription",
    ) -> bool:
        """Entry point used by OPC-UA — derives the source from the OPC mode."""
        source = _OPCUA_MODE_TO_SOURCE.get(mode, "sub")
        tag_key = f"{source}:{name}"
        return await self._enqueue(source, name, tag_key, value, ts_str, quality)

    async def _enqueue(
        self,
        source: str,
        name: str,
        tag_key: str,
        value: Any,
        ts_str: str,
        quality: str,
    ) -> bool:
        async with self._lock:
            if len(self._queue) >= self.config.max_queue_size:
                if not self._backpressure_warned:
                    self.logger.warning(
                        f"[MQTT-PUB] Queue full ({self.config.max_queue_size}) "
                        "– dropping oldest"
                    )
                    self._backpressure_warned = True
                self.metrics.record_error()
            else:
                self._backpressure_warned = False
            self._queue.append({
                "source":    source,
                "name":      name,
                "tag_key":   tag_key,
                "value":     value,
                "timestamp": ts_str,
                "quality":   quality,
            })
            return True

    # ─────────────────────────────────────────────────────────────────────
    # Flush
    # ─────────────────────────────────────────────────────────────────────

    def _format_topic(self, item: Dict[str, Any]) -> str:
        try:
            return self.config.topic_template.format(
                source=item["source"],
                name=item["name"],
                tag_key=item["tag_key"],
            )
        except (KeyError, IndexError) as exc:
            self.logger.warning(
                f"[MQTT-PUB] topic_template error "
                f"'{self.config.topic_template}': {exc} – using fallback"
            )
            return f"plc/{item['source']}/{item['name']}"

    def _format_payload(self, item: Dict[str, Any]) -> bytes:
        if self.config.payload_format == "raw":
            v = item["value"]
            return b"" if v is None else str(v).encode("utf-8")
        body: Dict[str, Any] = {
            "name":   item["name"],
            "value":  item["value"],
            "source": item["source"],
        }
        if self.config.include_timestamp:
            body["timestamp"] = item["timestamp"]
        if self.config.include_quality:
            body["quality"] = item["quality"]
        return json.dumps(body, default=str, separators=(",", ":")).encode("utf-8")

    async def flush(self) -> int:
        if not self._connected:
            if not await self._connect():
                # Stay disconnected this cycle; back-off grows.
                self._reconnect_delay = min(
                    self._reconnect_delay * self.config.reconnect_backoff_multiplier,
                    self.config.max_reconnect_delay,
                )
                return 0

        async with self._lock:
            if not self._queue:
                return 0
            batch = []
            while self._queue and len(batch) < self.config.batch_size:
                batch.append(self._queue.popleft())

        if not batch:
            return 0

        published = 0
        try:
            for item in batch:
                topic   = self._format_topic(item)
                payload = self._format_payload(item)
                await self._client_ctx.publish(
                    topic, payload,
                    qos=self.config.qos,
                    retain=self.config.retain,
                )
                published += 1
            self._total_writes += published
            self.logger.debug(f"[MQTT-PUB] Published {published} message(s)")
            return published
        except Exception as exc:
            self._total_errors += 1
            self.metrics.record_error()
            self.logger.error(
                f"[MQTT-PUB] Publish failed after {published}/{len(batch)} – "
                f"will reconnect: {exc}"
            )
            await self._disconnect()
            unsent = batch[published:]
            async with self._lock:
                free = self.config.max_queue_size - len(self._queue)
                if free < len(unsent):
                    dropped = len(unsent) - free
                    self.logger.warning(
                        f"[MQTT-PUB] Queue near capacity on retry; "
                        f"dropped {dropped} oldest unpublished message(s)"
                    )
                    unsent = unsent[dropped:]
                for it in reversed(unsent):
                    self._queue.appendleft(it)
            return published

    async def auto_flush_task(self) -> None:
        while True:
            await asyncio.sleep(self.config.flush_interval_sec)
            try:
                await self.flush()
            except Exception:
                self.logger.exception("[MQTT-PUB] Auto-flush error")

    # ─────────────────────────────────────────────────────────────────────
    # Stats
    # ─────────────────────────────────────────────────────────────────────

    def get_stats(self) -> Dict[str, Any]:
        return {
            "host":              self.config.host,
            "port":              self.config.port,
            "protocol_version":  self.config.protocol_version,
            "topic_template":    self.config.topic_template,
            "payload_format":    self.config.payload_format,
            "qos":               self.config.qos,
            "retain":            self.config.retain,
            "queue_size":        len(self._queue),
            "total_writes":      self._total_writes,
            "total_errors":      self._total_errors,
            "connected":         self._connected,
        }

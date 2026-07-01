"""
templates/WRITER_TEMPLATE.py
══════════════════════════════════════════════════════════════════════════════
Copy this file to  writers/<yourwriter>.py  and search-replace  WRITER  with
your sink name (e.g. mqtt, kafka, influxdb_v3, webhook, …).

A "writer" is a sink that RECEIVES values from any protocol client and
forwards them to an external system.  Writers are protocol-agnostic: they
receive the same (tag_key, name, value, ts_str) tuple regardless of whether
the source was OPC-UA, Modbus, Siemens S7, or MQTT.

Checklist
──────────
□  1. writers/<writer>.py           ← this file, renamed
□  2. config/models.py              ← add WRITERConfig dataclass
□  3. config/loader.py              ← add AppConfig.writer field + parsing block
□  4. app.py                        ← init + optional task + shutdown flush
□  5. config.json                   ← "writer": { "enabled": false, … }

Design rules
────────────
• __init__         – store config/metrics/logger, allocate queue, NO I/O
• initialize()     – open connections (called from app.py before tasks start)
• write()          – called from client tasks; MUST be async, append to queue
• flush()          – drain queue to the external system; called by auto_flush
• auto_flush_task()– runs forever; calls flush() on interval
• close()          – release connections (called from app._shutdown)
• get_stats()      – return dict for REST /status endpoint

Queue pattern (always use deque with maxlen for back-pressure)
──────────────────────────────────────────────────────────────
Items are appended in write() and popped in flush().
On flush error, items are returned to the front of the queue so they
are retried on the next flush cycle – no data is silently dropped.
"""

from __future__ import annotations

import asyncio
import logging
from collections import deque
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from core.metrics import Metrics

# ── Replace WRITERConfig below with the real class from config/models.py ──────
# from config.models import WRITERConfig
# ─────────────────────────────────────────────────────────────────────────────
try:
    from config.models import WRITERConfig   # type: ignore[attr-defined]
except ImportError:
    from dataclasses import dataclass, field
    @dataclass
    class WRITERConfig:                      # type: ignore[no-redef]
        """Placeholder – replace with your real config class."""
        enabled:            bool  = False
        max_queue_size:     int   = 5000
        batch_size:         int   = 50
        flush_interval_sec: float = 5.0


class WRITERWriter:                       # ← rename to e.g. MQTTWriter, KafkaWriter

    def __init__(
        self,
        config: "WRITERConfig",
        metrics: Metrics,
        logger: logging.Logger,
    ) -> None:
        self.config  = config
        self.metrics = metrics
        # Always use a child logger so log lines are prefixed with the writer name
        self.logger  = logger.getChild("WRITER")   # ← replace WRITER

        # In-memory queue with hard cap (back-pressure)
        self._queue: deque = deque(maxlen=config.max_queue_size)
        self._lock  = asyncio.Lock()

        # Track lifecycle state
        self._total_writes = 0
        self._total_errors = 0
        self._backpressure_warned = False

        # ── YOUR CODE HERE: declare any connection handles ────────────────────
        # self._client = None
        # ─────────────────────────────────────────────────────────────────────

    # ─────────────────────────────────────────────────────────────────────────
    # Lifecycle
    # ─────────────────────────────────────────────────────────────────────────

    async def initialize(self) -> None:
        """
        Open the external connection.
        Called from app.py BEFORE tasks are started.
        Raise on failure – app.py will log the error and disable this writer.
        """
        try:
            # ── YOUR CODE HERE ────────────────────────────────────────────────
            # from yourlib import AsyncClient
            # self._client = AsyncClient(self.config.host, self.config.port)
            # await self._client.connect()
            # ─────────────────────────────────────────────────────────────────
            self.logger.info(
                f"[WRITER] Connected"
                # ── YOUR CODE HERE: log target ────────────────────────────────
                # f" {self.config.host}:{self.config.port}"
                # ─────────────────────────────────────────────────────────────
            )
        except ImportError:
            raise ImportError(
                # ── YOUR CODE HERE ────────────────────────────────────────────
                "<library> not installed.  Run: pip install <package>"
                # ─────────────────────────────────────────────────────────────
            )
        except Exception as exc:
            self.logger.error(f"[WRITER] Connection failed: {exc}")
            raise

    async def close(self) -> None:
        """Release connection.  Called from app._shutdown()."""
        # ── YOUR CODE HERE ────────────────────────────────────────────────────
        # if self._client:
        #     await self._client.disconnect()
        # ─────────────────────────────────────────────────────────────────────
        self.logger.info("[WRITER] Connection closed")

    # ─────────────────────────────────────────────────────────────────────────
    # Data ingestion
    # ─────────────────────────────────────────────────────────────────────────

    async def write(
        self,
        tag_key:       str,    # e.g. "mqtt:SensorA" – protocol:name
        name:          str,    # human-readable tag name
        value:         Any,    # bool | int | float | str | None
        plc_timestamp: str,    # ISO-8601 string from format_timestamp()
        quality:       str = "Good",
    ) -> bool:
        """
        Enqueue one data point.  Returns True on success, False if queue full.
        This method is called from inside protocol polling tasks and MUST be
        non-blocking (queue only – never do I/O here).
        """
        async with self._lock:
            if len(self._queue) >= self.config.max_queue_size:
                if not self._backpressure_warned:
                    self.logger.warning(
                        f"[WRITER] Queue full ({self.config.max_queue_size} items) – dropping oldest"
                    )
                    self._backpressure_warned = True
                self.metrics.record_error()
                # deque(maxlen=…) auto-drops from the left when full
            else:
                self._backpressure_warned = False

            # ── YOUR CODE HERE: build the item that flush() will consume ──────
            self._queue.append({
                "tag_key":   tag_key,
                "name":      name,
                "value":     value,
                "timestamp": plc_timestamp,
                "quality":   quality,
            })
            # ─────────────────────────────────────────────────────────────────
            return True

    # ─────────────────────────────────────────────────────────────────────────
    # Flush
    # ─────────────────────────────────────────────────────────────────────────

    async def flush(self) -> int:
        """
        Drain up to batch_size items from the queue and send them.
        Returns the number of items successfully written.
        On error, items are returned to the front of the queue.
        """
        async with self._lock:
            if not self._queue:
                return 0
            batch = []
            while self._queue and len(batch) < self.config.batch_size:
                batch.append(self._queue.popleft())

        if not batch:
            return 0

        try:
            # ── YOUR CODE HERE: send the batch to the external system ─────────
            # for item in batch:
            #     await self._client.publish(item["tag_key"], item["value"])
            # ─────────────────────────────────────────────────────────────────
            self._total_writes += len(batch)
            self.logger.debug(f"[WRITER] Flushed {len(batch)} items")
            return len(batch)

        except Exception as exc:
            self._total_errors += 1
            self.logger.error(f"[WRITER] Flush failed: {exc}")
            self.metrics.record_error()
            # Re-queue failed items at the front so they are retried
            async with self._lock:
                for item in reversed(batch):
                    self._queue.appendleft(item)
            return 0

    async def auto_flush_task(self) -> None:
        """Background task: flush on a fixed interval.  Register in app.py."""
        while True:
            await asyncio.sleep(self.config.flush_interval_sec)
            try:
                await self.flush()
            except Exception:
                self.logger.exception("[WRITER] Auto-flush error")

    # ─────────────────────────────────────────────────────────────────────────
    # Stats
    # ─────────────────────────────────────────────────────────────────────────

    def get_stats(self) -> Dict[str, Any]:
        """Return a dict for the REST /status endpoint."""
        return {
            # ── YOUR CODE HERE: add connection-specific fields ────────────────
            # "host": self.config.host,
            # "port": self.config.port,
            # ─────────────────────────────────────────────────────────────────
            "queue_size":    len(self._queue),
            "total_writes":  self._total_writes,
            "total_errors":  self._total_errors,
        }

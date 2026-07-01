"""
writers/influxdb.py
InfluxDB 2.x writer with batched async writes.
"""

from __future__ import annotations

import asyncio
import logging
from collections import deque
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from config.models import InfluxDBConfig
from core.metrics import Metrics
from core.utils import TIMESTAMP_FORMAT


class InfluxDBWriter:
    """
    InfluxDB 2.x writer with batched async writes.

    Data is written as line protocol with:
    - measurement: configurable (default: opcua_values)
    - tags:   name, mode (subscription/polling), quality
    - fields: value (float or string)
    - timestamp: PLC timestamp in nanoseconds
    """

    def __init__(self, config: InfluxDBConfig, metrics: Metrics, logger: logging.Logger):
        self.config = config
        self.metrics = metrics
        self.logger = logger.getChild("influxdb")

        self._queue: deque = deque(maxlen=config.max_queue_size)
        self._lock = asyncio.Lock()
        self._backpressure_warned = False
        self._client = None
        self._write_api = None
        self._total_writes = 0
        self._total_errors = 0

    async def initialize(self) -> None:
        """Initialize InfluxDB connection."""
        try:
            from influxdb_client import InfluxDBClient
            from influxdb_client.client.write_api import SYNCHRONOUS

            self._client = InfluxDBClient(
                url=self.config.url,
                token=self.config.token,
                org=self.config.org,
                timeout=self.config.timeout_ms,
            )
            health = self._client.health()
            if health.status != "pass":
                raise ConnectionError(f"InfluxDB health check failed: {health.message}")
            # SYNCHRONOUS: write() blocks until HTTP returns and raises on failure.
            # We dispatch it to an executor in flush() so it doesn't stall the
            # asyncio loop, and rely on our own deque + retry logic for buffering.
            # ASYNCHRONOUS would add an invisible third buffer inside the client
            # library that grows unboundedly when the server is slow.
            self._write_api = self._client.write_api(write_options=SYNCHRONOUS)
            self.logger.info(
                f"InfluxDB connected: {self.config.url} | "
                f"Org: {self.config.org} | Bucket: {self.config.bucket}"
            )
        except ImportError:
            raise ImportError("influxdb-client not installed. Install with: pip install influxdb-client")
        except Exception as e:
            self.logger.error(f"InfluxDB connection failed: {e}")
            raise

    async def close(self) -> None:
        if self._write_api:
            self._write_api.close()
        if self._client:
            self._client.close()
        self.logger.info("InfluxDB connection closed")

    async def add(
        self,
        name: str,
        value: Any,
        plc_timestamp: str,
        quality: str,
        mode: str = "subscription",
    ) -> bool:
        """Add a data point to the write queue."""
        # Parse timestamp outside the lock — it's pure CPU work and does not
        # need serialisation. The lock only gates the deque append.
        if self.config.use_ingest_timestamp:
            ts_ns = int(datetime.now(timezone.utc).timestamp() * 1e9)
        else:
            try:
                ts = datetime.strptime(plc_timestamp, TIMESTAMP_FORMAT[:-3] + "%f")
                if ts.tzinfo is None:
                    ts = ts.replace(tzinfo=timezone.utc)
                ts_ns = int(ts.timestamp() * 1e9)
            except Exception:
                ts_ns = int(datetime.now(timezone.utc).timestamp() * 1e9)

        # Quality routing: tag (high cardinality, indexed, fast filter) or
        # field (low cardinality, not indexed, slower filter but no index growth).
        # See InfluxDBConfig.quality_as_field for the trade-off.
        if self.config.quality_as_field:
            tags = {"name": name, "mode": mode}
            fields = self._build_fields(value)
            fields["quality"] = quality
        else:
            tags = {"name": name, "mode": mode, "quality": quality}
            fields = self._build_fields(value)

        point = {
            "measurement": self.config.measurement,
            "tags": tags,
            "fields": fields,
            "time": ts_ns,
        }

        async with self._lock:
            if len(self._queue) >= self.config.max_queue_size:
                if not self._backpressure_warned:
                    self.logger.warning(
                        f"InfluxDB queue full ({self.config.max_queue_size}), dropping oldest points"
                    )
                    self._backpressure_warned = True
                self.metrics.record_error()
            else:
                self._backpressure_warned = False
            self._queue.append(point)
            return True

    @staticmethod
    def _build_fields(value: Any) -> Dict[str, Any]:
        """
        Route the value to a field whose type matches the InfluxDB schema.
        InfluxDB locks each field's type at first write per measurement, so
        a plain `value` field cannot hold both float and string. Numeric
        (incl. bool) goes to `value` (float); anything else goes to
        `value_str` (string). Prevents 422 'field type conflict' errors.
        """
        if value is None:
            return {"value_str": ""}
        # bool is a subclass of int; float(True)=1.0 / float(False)=0.0
        if isinstance(value, (bool, int, float)):
            return {"value": float(value)}
        try:
            return {"value": float(value)}
        except (TypeError, ValueError):
            return {"value_str": str(value)}

    async def flush(self) -> int:
        """Flush queued points to InfluxDB."""
        async with self._lock:
            if not self._queue:
                return 0
            batch = []
            while self._queue and len(batch) < self.config.batch_size:
                batch.append(self._queue.popleft())
            if not batch:
                return 0

        try:
            from influxdb_client import Point
            points = []
            for p in batch:
                point = Point(p["measurement"])
                for tag_key, tag_val in p["tags"].items():
                    point = point.tag(tag_key, tag_val)
                for field_key, field_val in p["fields"].items():
                    point = point.field(field_key, field_val)
                point = point.time(p["time"])
                points.append(point)
            # SYNCHRONOUS write() blocks on HTTP — offload to an executor thread
            # so the asyncio loop keeps servicing tasks during slow Influx writes.
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(
                None,
                lambda: self._write_api.write(
                    bucket=self.config.bucket, org=self.config.org, record=points
                ),
            )
            self._total_writes += len(points)
            self.logger.debug(f"InfluxDB: wrote {len(points)} points")
            return len(points)
        except Exception as e:
            self._total_errors += 1
            self.metrics.record_error()

            # 4xx (esp. 422 'unprocessable entity' from a field-type conflict)
            # is not transient — re-queueing the same batch will fail every
            # subsequent flush forever, blocking all newer points behind it.
            # Drop the batch loudly and move on. 5xx / network errors fall
            # through to the retry path below.
            try:
                from influxdb_client.rest import ApiException
            except ImportError:
                ApiException = None  # type: ignore
            status = getattr(e, "status", None)
            is_client_error = (
                ApiException is not None
                and isinstance(e, ApiException)
                and status is not None
                and 400 <= status < 500
            )
            if is_client_error:
                self.logger.error(
                    f"InfluxDB rejected batch ({len(batch)} point(s) DROPPED, "
                    f"HTTP {status}): {getattr(e, 'reason', '')} | "
                    f"{getattr(e, 'body', '')}"
                )
                return 0

            self.logger.error(f"InfluxDB write failed: {e}")
            async with self._lock:
                # Re-queue what fits; drop OLDEST on overflow so newer points
                # that arrived during the flush are not silently lost.
                free = self.config.max_queue_size - len(self._queue)
                if free < len(batch):
                    dropped = len(batch) - free
                    self.logger.warning(
                        f"InfluxDB queue near capacity on retry; "
                        f"dropped {dropped} oldest unflushed point(s)"
                    )
                    batch = batch[dropped:]
                for p in reversed(batch):
                    self._queue.appendleft(p)
            return 0

    async def auto_flush_task(self) -> None:
        while True:
            await asyncio.sleep(self.config.flush_interval_sec)
            try:
                await self.flush()
            except Exception:
                self.logger.exception("InfluxDB auto-flush error")

    def get_stats(self) -> Dict[str, Any]:
        return {
            "url": self.config.url,
            "org": self.config.org,
            "bucket": self.config.bucket,
            "queue_size": len(self._queue),
            "total_writes": self._total_writes,
            "total_errors": self._total_errors,
            "connected": self._client is not None,
        }

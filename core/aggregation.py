"""
core/aggregation.py
Time-based aggregation of node values (avg, min, max, …).
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, TYPE_CHECKING

from config.models import NodeConfig, AggregationConfig
from core.enums import AggregationType, AggregationInterval
from core.utils import format_timestamp

if TYPE_CHECKING:
    from writers.csv_writer import CSVWriter
    from writers.database import DatabaseWriter
    from writers.influxdb import InfluxDBWriter
    from writers.thrift import ThriftWriter


@dataclass
class AggregationBuffer:
    """Buffer for collecting values during aggregation interval."""
    values: List[float] = field(default_factory=list)
    timestamps: List[datetime] = field(default_factory=list)
    qualities: List[str] = field(default_factory=list)
    interval_start: Optional[datetime] = None


class AggregationManager:
    """
    Manages time-based aggregation of node values.
    Calculates aggregates (avg, min, max, etc.) at configured intervals.
    """

    def __init__(
        self,
        nodes: List[NodeConfig],
        csv_writer: Optional["CSVWriter"],
        db_writer: Optional["DatabaseWriter"],
        influx_writer: Optional["InfluxDBWriter"],
        thrift_writer: Optional["ThriftWriter"],
        logger: logging.Logger,
    ):
        self.logger = logger.getChild("aggregation")
        self.csv_writer = csv_writer
        self.db_writer = db_writer
        self.influx_writer = influx_writer
        self.thrift_writer = thrift_writer

        self._configs: Dict[str, NodeConfig] = {
            n.node_id: n for n in nodes
            if n.aggregation.type != AggregationType.NONE
        }
        self._buffers: Dict[str, AggregationBuffer] = {
            nid: AggregationBuffer() for nid in self._configs
        }
        self._tasks: List[asyncio.Task] = []
        self._lock = asyncio.Lock()
        self._aggregate_count = 0

    @property
    def has_aggregations(self) -> bool:
        return len(self._configs) > 0

    def needs_aggregation(self, node_id: str) -> bool:
        return node_id in self._configs

    # Hard cap on samples per buffer window. Prevents unbounded RAM growth
    # for long intervals (e.g. 1-hour avg) at fast poll rates (e.g. 100 ms).
    # 10,000 samples ≈ 3 hours at 1 Hz — more than enough for any realistic
    # aggregation interval; excess samples are dropped with a one-time warning.
    _MAX_BUFFER_SAMPLES = 10_000

    async def add_value(self, node_id: str, value: Any, timestamp: datetime, quality: str) -> None:
        """Add a value to the aggregation buffer."""
        if node_id not in self._configs:
            return
        try:
            numeric_value = float(value)
        except (TypeError, ValueError):
            self.logger.debug(f"Non-numeric value for {node_id}: {value}")
            return

        async with self._lock:
            buffer = self._buffers[node_id]
            if buffer.interval_start is None:
                config = self._configs[node_id]
                buffer.interval_start = self._get_interval_start(timestamp, config.aggregation)
            if len(buffer.values) >= self._MAX_BUFFER_SAMPLES:
                # Trim oldest to keep memory bounded; log only on first overflow
                if len(buffer.values) == self._MAX_BUFFER_SAMPLES:
                    cfg = self._configs[node_id]
                    self.logger.warning(
                        f"[AGG] Buffer for '{cfg.name}' hit {self._MAX_BUFFER_SAMPLES} "
                        "samples — oldest values discarded. Consider a shorter interval."
                    )
                buffer.values.pop(0)
                buffer.timestamps.pop(0)
                buffer.qualities.pop(0)
            buffer.values.append(numeric_value)
            buffer.timestamps.append(timestamp)
            buffer.qualities.append(quality)

    def _get_interval_start(self, ts: datetime, config: AggregationConfig) -> datetime:
        """Calculate the start of the current interval."""
        if not config.align_to_interval:
            return ts
        if config.interval == AggregationInterval.MINUTE:
            return ts.replace(second=0, microsecond=0)
        elif config.interval == AggregationInterval.HOUR:
            return ts.replace(minute=0, second=0, microsecond=0)
        elif config.interval == AggregationInterval.DAY:
            return ts.replace(hour=0, minute=0, second=0, microsecond=0)
        else:  # CUSTOM
            epoch = datetime(2000, 1, 1, tzinfo=ts.tzinfo)
            seconds_since_epoch = (ts - epoch).total_seconds()
            interval_start_seconds = (seconds_since_epoch // config.custom_seconds) * config.custom_seconds
            return epoch + timedelta(seconds=interval_start_seconds)

    def _calculate_aggregate(self, values: List[float], agg_type: AggregationType) -> Optional[float]:
        """Calculate aggregate value."""
        if not values:
            return None
        if agg_type == AggregationType.AVERAGE:
            return sum(values) / len(values)
        elif agg_type == AggregationType.MIN:
            return min(values)
        elif agg_type == AggregationType.MAX:
            return max(values)
        elif agg_type == AggregationType.SUM:
            return sum(values)
        elif agg_type == AggregationType.COUNT:
            return float(len(values))
        elif agg_type == AggregationType.FIRST:
            return values[0]
        elif agg_type == AggregationType.LAST:
            return values[-1]
        return None

    async def _flush_buffer(self, node_id: str, force: bool = False) -> bool:
        """Flush aggregation buffer if interval has passed. Returns True if flushed."""
        # --- Phase 1: snapshot and reset under lock (no I/O here) ---
        async with self._lock:
            buffer = self._buffers[node_id]
            config = self._configs[node_id]

            if not buffer.values or buffer.interval_start is None:
                return False

            now = datetime.now(timezone.utc)
            interval_end = buffer.interval_start + timedelta(seconds=config.aggregation.interval_seconds)

            if not force and now < interval_end:
                return False

            agg_value = self._calculate_aggregate(buffer.values, config.aggregation.type)
            if agg_value is None:
                buffer.values.clear()
                buffer.timestamps.clear()
                buffer.qualities.clear()
                buffer.interval_start = None
                return False

            good_count = sum(1 for q in buffer.qualities if q.startswith("Good"))
            quality = "Good" if good_count > len(buffer.qualities) / 2 else "Uncertain"
            sample_count = len(buffer.values)
            interval_start_snap = buffer.interval_start

            # Reset buffer while still under lock so new values can accumulate
            # immediately without waiting for the I/O phase to complete.
            buffer.values.clear()
            buffer.timestamps.clear()
            buffer.qualities.clear()
            buffer.interval_start = self._get_interval_start(now, config.aggregation)

        # --- Phase 2: dispatch I/O outside the lock ---
        ts_str = format_timestamp(interval_end)
        agg_name = f"{config.name}_{config.aggregation.type.value}"
        rounded = round(agg_value, 6)

        self.logger.debug(
            f"Aggregate {agg_name}: {rounded:.4f} "
            f"({sample_count} samples, {interval_start_snap} - {interval_end})"
        )

        storage_tasks = []
        if self.csv_writer:
            storage_tasks.append(
                self.csv_writer.update_aggregation(
                    f"{node_id}_agg", agg_name, ts_str, rounded, quality
                )
            )
        if self.db_writer:
            storage_tasks.append(
                self.db_writer.add(agg_name, rounded, ts_str, quality)
            )
        if self.influx_writer:
            storage_tasks.append(
                self.influx_writer.add(agg_name, rounded, ts_str, quality, mode="aggregation")
            )
        if self.thrift_writer:
            storage_tasks.append(
                self.thrift_writer.add(agg_name, rounded, ts_str, quality, mode="aggregation")
            )
        if storage_tasks:
            await asyncio.gather(*storage_tasks, return_exceptions=True)

        self._aggregate_count += 1
        return True

    async def start(self) -> None:
        """Start aggregation flush tasks."""
        if not self._configs:
            return
        intervals: Dict[int, List[str]] = {}
        for node_id, config in self._configs.items():
            interval = config.aggregation.interval_seconds
            if interval not in intervals:
                intervals[interval] = []
            intervals[interval].append(node_id)

        for interval_sec, node_ids in intervals.items():
            task = asyncio.create_task(
                self._aggregation_loop(interval_sec, node_ids),
                name=f"agg_{interval_sec}s",
            )
            self._tasks.append(task)
            self.logger.info(f"Started aggregation task: {len(node_ids)} nodes every {interval_sec}s")

    async def stop(self) -> None:
        """Stop aggregation tasks and flush remaining buffers."""
        for task in self._tasks:
            if not task.done():
                task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
            self._tasks.clear()
        for node_id in self._configs:
            await self._flush_buffer(node_id, force=True)

    async def _aggregation_loop(self, interval_sec: int, node_ids: List[str]) -> None:
        """Periodic aggregation flush loop."""
        now = datetime.now(timezone.utc)
        seconds_past = now.second + now.microsecond / 1_000_000
        if interval_sec >= 3600:
            seconds_past += now.minute * 60
        if interval_sec >= 86400:
            seconds_past += now.hour * 3600
        initial_wait = interval_sec - (seconds_past % interval_sec)
        self.logger.debug(f"Aggregation loop ({interval_sec}s): waiting {initial_wait:.1f}s for alignment")
        await asyncio.sleep(initial_wait)

        while True:
            for node_id in node_ids:
                try:
                    await self._flush_buffer(node_id)
                except Exception:
                    self.logger.exception(f"Error flushing aggregate for {node_id}")
            await asyncio.sleep(interval_sec)

    def get_stats(self) -> Dict[str, Any]:
        """Get aggregation statistics."""
        return {
            "nodes_with_aggregation": len(self._configs),
            "total_aggregates_written": self._aggregate_count,
            "buffers": {
                self._configs[nid].name: len(buf.values)
                for nid, buf in self._buffers.items()
            },
        }

"""
writers/csv_writer.py
CSV writer – routes data to three separate files:
  opcua_sub.csv   Subscription data
  opcua_poll.csv  Polling data
  opcua_avg.csv   Aggregated values
"""

from __future__ import annotations

import asyncio
import csv
import logging
from enum import Enum
from pathlib import Path
from typing import Any, Dict, List

from config.models import CSVConfig
from core.metrics import Metrics


class CSVOutputType(Enum):
    """Type of CSV output for routing data to correct file."""
    SUBSCRIPTION = "subscription"
    POLLING = "polling"
    AGGREGATION = "aggregation"


class CSVWriter:
    """
    CSV writer that outputs to 3 separate files.
    Field order: Name, PLC_Timestamp, Value, Quality
    """

    HEADER = ["Name", "PLC_Timestamp", "Value", "Quality"]

    def __init__(self, config: CSVConfig, metrics: Metrics, logger: logging.Logger):
        self.config = config
        self.metrics = metrics
        self.logger = logger.getChild("csv")

        base_path = Path(config.file)
        base_dir = base_path.parent
        base_dir.mkdir(parents=True, exist_ok=True)

        self.file_paths = {
            CSVOutputType.SUBSCRIPTION: base_dir / "opcua_sub.csv",
            CSVOutputType.POLLING:      base_dir / "opcua_poll.csv",
            CSVOutputType.AGGREGATION:  base_dir / "opcua_avg.csv",
        }
        self._caches: Dict[CSVOutputType, Dict[str, List[Any]]] = {t: {} for t in CSVOutputType}
        self._dirty:  Dict[CSVOutputType, bool] = {t: False for t in CSVOutputType}
        self._lock = asyncio.Lock()

        self.logger.info("CSV files configured:")
        for output_type, path in self.file_paths.items():
            self.logger.info(f"  {output_type.value}: {path}")

    async def update(
        self, key: str, name: str, plc_timestamp: str, value: Any,
        quality: str, output_type: CSVOutputType,
    ) -> None:
        """Update cache for specific output type."""
        async with self._lock:
            self._caches[output_type][key] = [name, plc_timestamp, value, quality]
            self._dirty[output_type] = True

    async def update_subscription(self, key: str, name: str, plc_timestamp: str,
                                   value: Any, quality: str) -> None:
        await self.update(key, name, plc_timestamp, value, quality, CSVOutputType.SUBSCRIPTION)

    async def update_polling(self, key: str, name: str, plc_timestamp: str,
                              value: Any, quality: str) -> None:
        await self.update(key, name, plc_timestamp, value, quality, CSVOutputType.POLLING)

    async def update_aggregation(self, key: str, name: str, plc_timestamp: str,
                                  value: Any, quality: str) -> None:
        await self.update(key, name, plc_timestamp, value, quality, CSVOutputType.AGGREGATION)

    async def flush(self) -> None:
        """Write all dirty caches to their respective files."""
        # Phase 1: snapshot dirty caches under the lock (no I/O)
        snapshots = {}
        async with self._lock:
            for output_type in CSVOutputType:
                if self._dirty[output_type]:
                    snapshots[output_type] = list(self._caches[output_type].values())
                    self._dirty[output_type] = False

        # Phase 2: write to disk outside the lock so update_*() calls are
        # not blocked during the file write.
        for output_type, rows in snapshots.items():
            try:
                file_path = self.file_paths[output_type]
                tmp_path = file_path.with_suffix(".tmp")
                with open(tmp_path, "w", newline="", encoding="utf-8") as f:
                    writer = csv.writer(f, delimiter=";")
                    writer.writerow(self.HEADER)
                    writer.writerows(rows)
                tmp_path.replace(file_path)   # atomic rename on POSIX
                self.metrics.total_csv_writes += 1
                self.logger.debug(f"CSV written: {file_path.name} ({len(rows)} rows)")
            except Exception:
                self.logger.exception(f"CSV write failed: {output_type.value}")
                self.metrics.record_error()
                # Re-mark as dirty so the next flush retries
                async with self._lock:
                    self._dirty[output_type] = True

    async def auto_flush_task(self) -> None:
        """Background flush task."""
        while True:
            await asyncio.sleep(self.config.flush_interval_sec)
            try:
                await self.flush()
            except Exception:
                self.logger.exception("CSV auto-flush error")

    def get_stats(self) -> Dict[str, Any]:
        """Get CSV statistics."""
        return {
            "files": {
                output_type.value: {
                    "path": str(self.file_paths[output_type]),
                    "cache_size": len(self._caches[output_type]),
                    "dirty": self._dirty[output_type],
                }
                for output_type in CSVOutputType
            }
        }

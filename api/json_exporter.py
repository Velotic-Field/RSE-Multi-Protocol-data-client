"""
api/json_exporter.py
Exports REST endpoint data to JSON files on disk at a configured interval.
Saves: health.json, metrics.json, prometheus.txt, nodes.json
"""

from __future__ import annotations

import asyncio
import json
import logging
from pathlib import Path
from typing import Dict, List, Optional, TYPE_CHECKING

from config.models import HealthConfig, NodeConfig
from core.enums import AggregationType, DeadbandType
from core.metrics import Metrics

if TYPE_CHECKING:
    from writers.csv_writer import CSVWriter
    from writers.database import DatabaseWriter
    from writers.influxdb import InfluxDBWriter
    from writers.mqtt_publisher import MQTTPublisherWriter


class JsonFileExporter:
    """
    Exports REST endpoint data to JSON files on disk.
    Saves: health.json, metrics.json, prometheus.txt, nodes.json
    """

    def __init__(
        self,
        config: HealthConfig,
        metrics: Metrics,
        nodes: List[NodeConfig],
        csv_writer: Optional["CSVWriter"],
        db_writer: Optional["DatabaseWriter"],
        influx_writer: Optional["InfluxDBWriter"],
        mqtt_pub_writer: Optional["MQTTPublisherWriter"],
        logger: logging.Logger,
    ):
        self.config = config
        self.metrics = metrics
        self.nodes = nodes
        self.csv_writer = csv_writer
        self.db_writer = db_writer
        self.influx_writer = influx_writer
        self.mqtt_pub_writer = mqtt_pub_writer
        self.logger = logger.getChild("json_export")

        self.export_dir = Path(config.json_export_dir)
        self.export_dir.mkdir(parents=True, exist_ok=True)

        self._node_modes = {n.node_id: n.mode.value for n in nodes}
        self._node_deadbands = {
            n.node_id: {"type": n.deadband.type.value, "value": n.deadband.value}
            for n in nodes if n.deadband.type != DeadbandType.NONE
        }
        self._node_aggregations = {
            n.node_id: {
                "type": n.aggregation.type.value,
                "interval": n.aggregation.interval.value,
                "interval_seconds": n.aggregation.interval_seconds,
            }
            for n in nodes if n.aggregation.type != AggregationType.NONE
        }
        self.logger.info(f"JSON file export to: {self.export_dir}")

    async def export_all(self) -> None:
        try:
            await self._export_health()
            await self._export_metrics()
            await self._export_prometheus()
            await self._export_nodes()
            self.logger.debug("JSON files exported")
        except Exception:
            self.logger.exception("JSON file export failed")

    async def _export_health(self) -> None:
        data = self.metrics.to_dict(self.config.timeout_sec)
        await self._write_json(self.export_dir / "health.json", data)

    async def _export_metrics(self) -> None:
        data = self.metrics.to_dict(self.config.timeout_sec)
        if self.csv_writer:
            data["csv"] = self.csv_writer.get_stats()
        if self.db_writer:
            data["sqlite"] = await self.db_writer.get_stats()
        if self.influx_writer:
            data["influxdb"] = self.influx_writer.get_stats()
        if self.mqtt_pub_writer:
            data["mqtt_publisher"] = self.mqtt_pub_writer.get_stats()
        await self._write_json(self.export_dir / "metrics.json", data)

    async def _export_prometheus(self) -> None:
        text = self.metrics.to_prometheus(self.config.timeout_sec)
        await self._write_text(self.export_dir / "prometheus.txt", text)

    async def _export_nodes(self) -> None:
        data = {
            "nodes": {
                nid: {
                    "last_update": ts.isoformat() if ts else None,
                    "last_value": self.metrics.node_last_value.get(nid),
                    "update_count": self.metrics.node_update_count.get(nid, 0),
                    "mode": self._node_modes.get(nid, "unknown"),
                    "deadband": self._node_deadbands.get(nid),
                    "aggregation": self._node_aggregations.get(nid),
                }
                for nid, ts in self.metrics.node_last_update.items()
            }
        }
        await self._write_json(self.export_dir / "nodes.json", data)

    @staticmethod
    def _sync_write_json(file_path: Path, data: Dict) -> None:
        temp_path = file_path.with_suffix(".tmp")
        try:
            with open(temp_path, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2, ensure_ascii=False, default=str)
            temp_path.replace(file_path)
        except Exception:
            if temp_path.exists():
                temp_path.unlink()
            raise

    @staticmethod
    def _sync_write_text(file_path: Path, text: str) -> None:
        temp_path = file_path.with_suffix(".tmp")
        try:
            with open(temp_path, "w", encoding="utf-8") as f:
                f.write(text)
            temp_path.replace(file_path)
        except Exception:
            if temp_path.exists():
                temp_path.unlink()
            raise

    async def _write_json(self, file_path: Path, data: Dict) -> None:
        # Offload to executor: json.dump(indent=2) for a multi-thousand-node
        # dataset can block the asyncio loop for tens of ms, stalling
        # subscriptions. default=str handles non-JSON-serialisable values
        # (e.g. datetime, Decimal) without raising.
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, self._sync_write_json, file_path, data)

    async def _write_text(self, file_path: Path, text: str) -> None:
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, self._sync_write_text, file_path, text)

    async def auto_export_task(self) -> None:
        while True:
            await asyncio.sleep(self.config.json_export_interval_sec)
            try:
                await self.export_all()
            except Exception:
                self.logger.exception("JSON auto-export error")

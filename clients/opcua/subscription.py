"""
clients/opcua/subscription.py
OPC-UA subscription handler – processes data-change notifications.
"""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import Any, Dict, Optional, TYPE_CHECKING

from core.deadband import DeadbandFilter
from core.aggregation import AggregationManager
from core.metrics import Metrics
from core.utils import format_timestamp, get_status_code_name
from core.value_expander import expand_value
from config.models import NodeConfig

if TYPE_CHECKING:
    from writers.csv_writer import CSVWriter
    from writers.database import DatabaseWriter
    from writers.influxdb import InfluxDBWriter
    from writers.thrift import ThriftWriter
    from writers.mqtt_publisher import MQTTPublisherWriter


class SubscriptionHandler:
    """Handles OPC-UA data change notifications."""

    def __init__(
        self,
        nodes: Dict[str, NodeConfig],
        csv_writer: Optional["CSVWriter"],
        db_writer: Optional["DatabaseWriter"],
        influx_writer: Optional["InfluxDBWriter"],
        thrift_writer: Optional["ThriftWriter"],
        mqtt_pub_writer: Optional["MQTTPublisherWriter"],
        metrics: Metrics,
        deadband_filter: DeadbandFilter,
        aggregation_manager: AggregationManager,
        logger: logging.Logger,
        log_values: bool = False,
    ):
        self.nodes = nodes
        self.csv_writer = csv_writer
        self.db_writer = db_writer
        self.influx_writer = influx_writer
        self.thrift_writer = thrift_writer
        self.mqtt_pub_writer = mqtt_pub_writer
        self.metrics = metrics
        self.deadband_filter = deadband_filter
        self.aggregation_manager = aggregation_manager
        self.logger = logger
        # Per-node InfluxDB write timing (for influxdb_polling_interval_ms overrides)
        self._last_influx_write_time: Dict[str, float] = {}  # {node_id: timestamp}
        # Per-node MQTT-publisher write timing (for mqtt_polling_interval_ms overrides)
        self._last_mqtt_pub_write_time: Dict[str, float] = {}  # {node_id: timestamp}
        self.log_values = log_values

    async def datachange_notification(self, node, val, data) -> None:
        """Process data change."""
        nid = node.nodeid.to_string()
        cfg = self.nodes.get(nid)

        if not cfg:
            self.logger.warning(f"Unknown node: {nid}")
            return

        try:
            dv = data.monitored_item.Value
            ts = dv.SourceTimestamp
            if ts is None:
                ts = datetime.now(timezone.utc)
            elif ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)

            ts_str = format_timestamp(ts)
            quality = get_status_code_name(dv.StatusCode)

            self.metrics.record_update(nid, val, ts)

            if not self.deadband_filter.should_pass(nid, val):
                if self.log_values:
                    self.logger.debug(f"[DEADBAND] {cfg.name} = {val} (filtered)")
                return

            needs_aggregation = self.aggregation_manager.needs_aggregation(nid)
            if needs_aggregation:
                await self.aggregation_manager.add_value(nid, val, ts, quality)
                if self.log_values:
                    self.logger.debug(f"[AGG] {cfg.name} = {val} (buffered)")

            # Throttle checks are evaluated ONCE per notification (before expansion)
            # because one OPC-UA notification delivers one atomic value (struct/array),
            # not one per expanded element.
            should_write_influx = True
            if self.influx_writer and cfg.influxdb_polling_interval_ms > 0:
                now_mono = time.monotonic()
                last_write = self._last_influx_write_time.get(nid, 0.0)
                elapsed_sec = now_mono - last_write
                required_sec = cfg.influxdb_polling_interval_ms / 1000.0
                # 5% tolerance: scheduler jitter pushes consecutive notifications
                # to ~0.99s instead of 1.00s; without slack we would drop ~33%
                # of the configured rate.
                if elapsed_sec < required_sec * 0.95:
                    should_write_influx = False
                else:
                    self._last_influx_write_time[nid] = now_mono

            should_write_mqtt_pub = True
            if self.mqtt_pub_writer and cfg.mqtt_polling_interval_ms > 0:
                # OPC-UA subscriptions are event-driven; the override throttles
                # publish rate of high-frequency notifications to the MQTT broker.
                now_mono = time.monotonic()
                last_write = self._last_mqtt_pub_write_time.get(nid, 0.0)
                elapsed_sec = now_mono - last_write
                required_sec = cfg.mqtt_polling_interval_ms / 1000.0
                # 5% tolerance for scheduler jitter (same as influx throttle above).
                if elapsed_sec < required_sec * 0.95:
                    should_write_mqtt_pub = False
                else:
                    self._last_mqtt_pub_write_time[nid] = now_mono

            # Expand complex values (arrays, structs, enums) into flat scalars.
            # Scalar nodes return [(cfg.name, val)] — zero overhead.
            storage_tasks = []
            for exp_name, exp_val in expand_value(cfg, val):
                if not needs_aggregation:
                    if self.csv_writer:
                        storage_tasks.append(
                            self.csv_writer.update_subscription(
                                nid, exp_name, ts_str, exp_val, quality
                            )
                        )
                    if self.db_writer:
                        storage_tasks.append(
                            self.db_writer.add(exp_name, exp_val, ts_str, quality)
                        )
                if self.influx_writer and should_write_influx:
                    storage_tasks.append(
                        self.influx_writer.add(
                            exp_name, exp_val, ts_str, quality, mode="subscription"
                        )
                    )
                if self.thrift_writer:
                    storage_tasks.append(
                        self.thrift_writer.add(
                            exp_name, exp_val, ts_str, quality, mode="subscription"
                        )
                    )
                if self.mqtt_pub_writer and should_write_mqtt_pub:
                    storage_tasks.append(
                        self.mqtt_pub_writer.add(
                            exp_name, exp_val, ts_str, quality, mode="subscription"
                        )
                    )

            if storage_tasks:
                results = await asyncio.gather(*storage_tasks, return_exceptions=True)
                for exc in results:
                    if isinstance(exc, Exception):
                        self.logger.error(f"[SUB] Storage error for {cfg.name}: {exc}")

            if self.log_values and not needs_aggregation:
                self.logger.info(f"{cfg.name} = {val} | {ts_str} | {quality}")

        except Exception:
            self.logger.exception(f"Error processing {nid}")
            self.metrics.record_error()

    async def status_change_notification(self, status) -> None:
        self.logger.warning(f"Subscription status changed: {status}")

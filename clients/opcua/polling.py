"""
clients/opcua/polling.py
Polling manager with subscription-cached value reads.

IMPORTANT: Uses OPC-UA Subscriptions internally to work around a Kepware issue
where direct reads return 0 values after the first read.  A background subscription
keeps values fresh; the polling loop reads from that cache at the configured interval.
"""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple, TYPE_CHECKING

from core.aggregation import AggregationManager
from core.deadband import DeadbandFilter
from core.metrics import Metrics
from core.utils import format_timestamp, get_status_code_name, make_timestamp_trigger_filter
from core.value_expander import expand_value
from config.models import NodeConfig

if TYPE_CHECKING:
    from asyncua import Client
    from writers.csv_writer import CSVWriter
    from writers.mqtt_publisher import MQTTPublisherWriter
    from writers.database import DatabaseWriter
    from writers.influxdb import InfluxDBWriter
    from writers.thrift import ThriftWriter


class PollingSubscriptionHandler:
    """
    Subscription handler that caches values for polling.
    Workaround for Kepware returning 0 on direct reads after the first read.
    """

    def __init__(
        self,
        value_cache: Dict[str, Tuple[Any, datetime, str]],
        cache_lock: asyncio.Lock,
        logger: logging.Logger,
        log_values: bool = False,
    ):
        self.value_cache = value_cache
        self.cache_lock = cache_lock
        self.logger = logger
        self.log_values = log_values
        self._update_count = 0

    def datachange_notification(self, node, val: Any, data: Any) -> None:
        try:
            node_id = node.nodeid.to_string()
            if hasattr(data, 'monitored_item') and data.monitored_item:
                source_ts = data.monitored_item.Value.SourceTimestamp
            else:
                source_ts = None
            if source_ts is None:
                source_ts = datetime.now(timezone.utc)
            elif source_ts.tzinfo is None:
                source_ts = source_ts.replace(tzinfo=timezone.utc)

            quality = "Good"
            if hasattr(data, 'monitored_item') and data.monitored_item:
                if data.monitored_item.Value.StatusCode:
                    quality = get_status_code_name(data.monitored_item.Value.StatusCode)

            self.value_cache[node_id] = (val, source_ts, quality)
            self._update_count += 1
            if self.log_values and self._update_count <= 10:
                self.logger.debug(f"[POLL CACHE] {node_id} = {val}")
        except Exception as e:
            self.logger.error(f"[POLL CACHE] Error caching value: {e}")

    def status_change_notification(self, status: Any) -> None:
        self.logger.info(f"[POLL CACHE] Subscription status: {status}")

    def event_notification(self, event: Any) -> None:
        pass


class PollingManager:
    """Manages cyclic polling of nodes configured for polling mode."""

    def __init__(
        self,
        client: "Client",
        server_url: str,
        security_config: Dict[str, Any],
        polling_groups: Dict[int, List[NodeConfig]],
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
        read_timeout_sec: float = 5.0,
        stats_interval_sec: int = 60,
        startup_delay_sec: float = 2.0,
        session_timeout_ms: int = 60000,
    ):
        self.client = client
        self.server_url = server_url
        self.security_config = security_config
        self.polling_groups = polling_groups
        self.csv_writer = csv_writer
        self.db_writer = db_writer
        self.influx_writer = influx_writer
        self.thrift_writer = thrift_writer
        self.mqtt_pub_writer = mqtt_pub_writer
        self.metrics = metrics
        self.deadband_filter = deadband_filter
        self.aggregation_manager = aggregation_manager
        self.logger = logger
        self.log_values = log_values
        self.read_timeout_sec = read_timeout_sec
        self.stats_interval_sec = stats_interval_sec
        self.startup_delay_sec = startup_delay_sec
        self.session_timeout_ms = session_timeout_ms

        self._tasks: List[asyncio.Task] = []
        self._stop_event = asyncio.Event()
        self._value_cache: Dict[str, Tuple[Any, datetime, str]] = {}
        self._cache_lock = asyncio.Lock()
        self._subscription = None
        self._subscription_handler = None

        self._poll_success_count: Dict[str, int] = {}
        self._poll_error_count: Dict[str, int] = {}
        self._poll_total_cycles: Dict[int, int] = {}
        self._last_poll_time: Dict[str, datetime] = {}
        self._last_stats_time: Optional[datetime] = None
        self._last_stats_success: int = 0
        self._last_stats_errors: int = 0
        self._consecutive_errors: int = 0
        # Per-node InfluxDB write timing (for influxdb_polling_interval_ms overrides)
        self._last_influx_write_time: Dict[str, float] = {}  # {node_id: timestamp}
        # Per-node MQTT-publisher write timing (for mqtt_polling_interval_ms overrides)
        self._last_mqtt_pub_write_time: Dict[str, float] = {}  # {node_id: timestamp}
        # Per-node CSV/DB/Thrift write timing (when InfluxDB or MQTT-pub runs
        # faster than polling_interval_ms)
        self._last_slow_sink_write_time: Dict[str, float] = {}  # {node_id: timestamp}
        # Actual asyncio loop interval per polling group (may be faster than the group key)
        self._loop_interval_ms: Dict[int, int] = {}  # {group_key_ms: loop_interval_ms}

    async def start(self) -> None:
        """Start polling using subscription-based value caching."""
        self._stop_event.clear()

        if self.startup_delay_sec > 0:
            self.logger.info(f"[POLL] Waiting {self.startup_delay_sec}s before starting...")
            await asyncio.sleep(self.startup_delay_sec)

        all_nodes = [n for nodes in self.polling_groups.values() for n in nodes]

        self._subscription_handler = PollingSubscriptionHandler(
            value_cache=self._value_cache,
            cache_lock=self._cache_lock,
            logger=self.logger,
            log_values=self.log_values,
        )

        try:
            self._subscription = await self.client.create_subscription(
                period=500,
                handler=self._subscription_handler,
            )
        except Exception as e:
            # Re-raise so the OPC-UA connection loop tears down and reconnects.
            # Returning silently here used to leave polling permanently dead.
            self.logger.error(f"[POLL] Failed to create subscription: {e}")
            raise

        subscribed = 0
        # StatusValueTimestamp trigger: server sends a notification on every scan
        # (timestamp change), not only on value change. Without this, unchanged
        # tags never refresh the cache and the polling loop reads stale data.
        ts_filter = make_timestamp_trigger_filter()
        for node_cfg in all_nodes:
            try:
                node = self.client.get_node(node_cfg.node_id)
                await self._subscription._subscribe(node, mfilter=ts_filter)
                subscribed += 1
            except Exception as e:
                self.logger.error(f"[POLL] Failed to subscribe {node_cfg.name}: {e}")
        self.logger.info(f"[POLL] Subscribed to {subscribed}/{len(all_nodes)} nodes for value caching")

        self.logger.info("[POLL] Waiting 2s for initial subscription values...")
        await asyncio.sleep(2.0)

        for interval_ms, nodes in self.polling_groups.items():
            self._poll_total_cycles[interval_ms] = 0
            for node in nodes:
                self._poll_success_count[node.node_id] = 0
                self._poll_error_count[node.node_id] = 0

        for interval_ms, nodes in self.polling_groups.items():
            task = asyncio.create_task(
                self._polling_loop(interval_ms, nodes), name=f"poll_{interval_ms}ms"
            )
            self._tasks.append(task)
            self.logger.info(
                f"[POLL] Started polling: {len(nodes)} nodes every {interval_ms}ms (subscription-cached)"
            )

        if self.stats_interval_sec > 0:
            self._tasks.append(
                asyncio.create_task(self._stats_logging_task(), name="poll_stats")
            )

    async def stop(self) -> None:
        """Stop all polling tasks."""
        self._stop_event.set()
        for task in self._tasks:
            if not task.done():
                task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
            self._tasks.clear()
        self._log_statistics()

    def _log_statistics(self) -> None:
        total_success = sum(self._poll_success_count.values())
        total_errors = sum(self._poll_error_count.values())
        total = total_success + total_errors
        if total > 0:
            success_rate = (total_success / total) * 100
            self.logger.info(
                f"Polling statistics: {total_success:,} success, {total_errors:,} errors "
                f"({success_rate:.1f}% success rate)"
            )
            for node_id, error_count in self._poll_error_count.items():
                if error_count > 0:
                    success = self._poll_success_count.get(node_id, 0)
                    self.logger.warning(f"  Node {node_id}: {success} success, {error_count} errors")

    def get_stats(self) -> Dict[str, Any]:
        return {
            "total_cycles": dict(self._poll_total_cycles),
            "success_count": dict(self._poll_success_count),
            "error_count": dict(self._poll_error_count),
            "last_poll_time": {nid: ts.isoformat() for nid, ts in self._last_poll_time.items()},
        }

    async def _stats_logging_task(self) -> None:
        self._last_stats_time = datetime.now(timezone.utc)
        self._last_stats_success = 0
        self._last_stats_errors = 0
        while True:
            await asyncio.sleep(self.stats_interval_sec)
            try:
                now = datetime.now(timezone.utc)
                current_success = sum(self._poll_success_count.values())
                current_errors = sum(self._poll_error_count.values())
                delta_success = current_success - self._last_stats_success
                delta_errors = current_errors - self._last_stats_errors
                delta_total = delta_success + delta_errors

                if delta_total > 0:
                    success_rate = (delta_success / delta_total) * 100
                    elapsed_sec = (now - self._last_stats_time).total_seconds()
                    polls_per_sec = delta_total / elapsed_sec if elapsed_sec > 0 else 0
                    log_msg = (
                        f"[POLL STATS] Last {self.stats_interval_sec}s: "
                        f"{delta_success:,} OK, {delta_errors:,} ERR "
                        f"({success_rate:.1f}% success, {polls_per_sec:.1f}/s)"
                    )
                    if delta_errors > 0:
                        self.logger.warning(log_msg)
                        for node_id, total_errors in self._poll_error_count.items():
                            if total_errors > 0:
                                last_poll = self._last_poll_time.get(node_id)
                                if last_poll:
                                    age_sec = (now - last_poll).total_seconds()
                                    if age_sec > self.stats_interval_sec:
                                        self.logger.warning(
                                            f"  ⚠ Node {node_id}: last successful poll {age_sec:.0f}s ago"
                                        )
                    else:
                        self.logger.info(log_msg)

                    for interval_ms, cycles in self._poll_total_cycles.items():
                        loop_ms = self._loop_interval_ms.get(interval_ms, interval_ms)
                        expected_cycles = (elapsed_sec * 1000) / loop_ms
                        actual_rate = (cycles / expected_cycles * 100) if expected_cycles > 0 else 0
                        if actual_rate < 95:
                            self.logger.warning(
                                f"  ⚠ {interval_ms}ms group: {cycles} cycles "
                                f"(expected ~{expected_cycles:.0f}, {actual_rate:.0f}%)"
                            )

                self._last_stats_time = now
                self._last_stats_success = current_success
                self._last_stats_errors = current_errors
                for interval_ms in self._poll_total_cycles:
                    self._poll_total_cycles[interval_ms] = 0
            except Exception:
                self.logger.exception("Error in polling stats task")

    async def _polling_loop(self, interval_ms: int, nodes: List[NodeConfig]) -> None:
        # The group key is polling_interval_ms (= CSV/DB/Thrift write rate).
        # If any node has a smaller influxdb_polling_interval_ms or
        # mqtt_polling_interval_ms, the loop must tick at that faster rate
        # so the fast sink gets fast data; CSV/DB/Thrift are throttled per-node
        # in _store_value() to polling_interval_ms.
        loop_interval_ms = interval_ms
        for node in nodes:
            if 0 < node.influxdb_polling_interval_ms < loop_interval_ms:
                loop_interval_ms = node.influxdb_polling_interval_ms
            if 0 < node.mqtt_polling_interval_ms < loop_interval_ms:
                loop_interval_ms = node.mqtt_polling_interval_ms
        self._loop_interval_ms[interval_ms] = loop_interval_ms
        interval_sec = loop_interval_ms / 1000.0

        if loop_interval_ms < interval_ms:
            self.logger.info(
                f"[POLL] Loop tick {loop_interval_ms}ms (InfluxDB/MQTT-pub rate); "
                f"CSV/DB/Thrift throttled to {interval_ms}ms: {len(nodes)} nodes"
            )
        else:
            self.logger.info(f"[POLL] Loop started for {interval_ms}ms: {len(nodes)} nodes")

        while not self._stop_event.is_set():
            cycle_start = time.monotonic()
            self._poll_total_cycles[interval_ms] += 1
            cycle_num = self._poll_total_cycles[interval_ms]
            try:
                success_count, error_count = await self._read_from_cache(nodes, cycle_num)
                if error_count == len(nodes):
                    self._consecutive_errors += 1
                    self.logger.error(
                        f"[POLL {interval_ms}ms] Cycle {cycle_num}: "
                        f"ALL {len(nodes)} nodes FAILED (no cached values)"
                    )
                elif error_count > 0:
                    self._consecutive_errors = 0
                    if cycle_num <= 3:
                        self.logger.warning(
                            f"[POLL {interval_ms}ms] Cycle {cycle_num}: "
                            f"{success_count} OK, {error_count} not in cache"
                        )
                else:
                    self._consecutive_errors = 0
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self._consecutive_errors += 1
                self.logger.error(f"[POLL {interval_ms}ms] Cycle {cycle_num} error: {type(e).__name__}: {e}")
                self.metrics.record_error()

            elapsed = time.monotonic() - cycle_start
            sleep_time = max(0, interval_sec - elapsed)
            if elapsed > interval_sec:
                self.logger.warning(
                    f"[POLL {interval_ms}ms] Cycle {cycle_num} took {elapsed*1000:.0f}ms, exceeds interval"
                )
            await asyncio.sleep(sleep_time)

    async def _read_from_cache(self, nodes: List[NodeConfig], cycle_num: int) -> Tuple[int, int]:
        success = 0
        errors = 0
        # Staleness threshold: if a cached value hasn't been refreshed in
        # 10× the configured polling interval (or 30s, whichever is greater),
        # treat it as stale rather than continuing to write the same value
        # every poll cycle. Catches the case where the subscription silently
        # stops delivering notifications for a single node while the connection
        # itself looks healthy (keepalive still passing).
        now_utc = datetime.now(timezone.utc)
        for node_cfg in nodes:
            try:
                cached = self._value_cache.get(node_cfg.node_id)
                if cached is None:
                    if cycle_num <= 3:
                        self.logger.warning(f"[POLL] No cached value for {node_cfg.name}")
                    self._poll_error_count[node_cfg.node_id] = \
                        self._poll_error_count.get(node_cfg.node_id, 0) + 1
                    errors += 1
                    continue

                value, ts, quality = cached
                if value is None:
                    self.logger.warning(f"[POLL] Cached null value for {node_cfg.name}")
                    self._poll_error_count[node_cfg.node_id] = \
                        self._poll_error_count.get(node_cfg.node_id, 0) + 1
                    errors += 1
                    continue

                # Staleness guard
                stale_threshold_sec = max(30.0, (node_cfg.polling_interval_ms / 1000.0) * 10)
                if (now_utc - ts).total_seconds() > stale_threshold_sec:
                    if cycle_num <= 3 or (cycle_num % 100) == 0:
                        self.logger.warning(
                            f"[POLL] Stale cache for {node_cfg.name}: "
                            f"last update {(now_utc - ts).total_seconds():.1f}s ago "
                            f"(threshold {stale_threshold_sec:.0f}s)"
                        )
                    quality = "Uncertain_LastUsableValue"

                ts_str = format_timestamp(ts)
                self._poll_success_count[node_cfg.node_id] = \
                    self._poll_success_count.get(node_cfg.node_id, 0) + 1
                self._last_poll_time[node_cfg.node_id] = datetime.now(timezone.utc)
                self.metrics.record_update(node_cfg.node_id, value, ts)

                if not self.deadband_filter.should_pass(node_cfg.node_id, value):
                    if self.log_values:
                        self.logger.debug(f"[POLL][DEADBAND] {node_cfg.name} = {value}")
                    success += 1
                    continue

                await self._store_value(node_cfg, value, ts_str, quality)
                if self.log_values:
                    self.logger.info(f"[POLL] {node_cfg.name} = {value} | {ts_str}")
                success += 1

            except Exception as e:
                self.logger.error(
                    f"[POLL] Error processing {node_cfg.name}: {type(e).__name__}: {e}"
                )
                self._poll_error_count[node_cfg.node_id] = \
                    self._poll_error_count.get(node_cfg.node_id, 0) + 1
                errors += 1

        return success, errors

    async def _store_value(
        self, node_cfg: NodeConfig, value: Any, ts_str: str, quality: str
    ) -> None:
        """Store value to all configured outputs."""
        needs_aggregation = self.aggregation_manager.needs_aggregation(node_cfg.node_id)
        if needs_aggregation:
            ts = datetime.now(timezone.utc)
            await self.aggregation_manager.add_value(node_cfg.node_id, value, ts, quality)
            if self.log_values:
                self.logger.debug(f"[POLL][AGG] {node_cfg.name} = {value} (buffered)")

        # When InfluxDB or MQTT-publisher is configured to run faster than
        # polling_interval_ms, the loop ticks at that faster rate. CSV/DB/Thrift
        # must then be throttled per-node to polling_interval_ms.
        slow_sink_due = True
        loop_runs_fast = (
            (0 < node_cfg.influxdb_polling_interval_ms < node_cfg.polling_interval_ms)
            or
            (0 < node_cfg.mqtt_polling_interval_ms < node_cfg.polling_interval_ms)
        )
        if loop_runs_fast:
            now_mono = time.monotonic()
            last = self._last_slow_sink_write_time.get(node_cfg.node_id, 0.0)
            required_sec = node_cfg.polling_interval_ms / 1000.0
            if (now_mono - last) < required_sec:
                slow_sink_due = False
            else:
                self._last_slow_sink_write_time[node_cfg.node_id] = now_mono

        # Throttle decisions are made ONCE per node per poll cycle (before
        # expansion) because throttling is per-notification, not per field.
        should_write_influx = True
        if self.influx_writer and node_cfg.influxdb_polling_interval_ms > 0:
            now_mono = time.monotonic()
            last_write = self._last_influx_write_time.get(node_cfg.node_id, 0.0)
            elapsed_sec = now_mono - last_write
            required_sec = node_cfg.influxdb_polling_interval_ms / 1000.0
            # 5% tolerance: asyncio.sleep jitter makes consecutive cycles arrive
            # at ~0.99s instead of exactly 1.00s; without slack we would skip
            # every drifting cycle and lose ~33% of the configured rate.
            if elapsed_sec < required_sec * 0.95:
                should_write_influx = False
            else:
                self._last_influx_write_time[node_cfg.node_id] = now_mono

        should_write_mqtt_pub = slow_sink_due   # default: follow slow-sink gate
        if self.mqtt_pub_writer and node_cfg.mqtt_polling_interval_ms > 0:
            now_mono = time.monotonic()
            last_write = self._last_mqtt_pub_write_time.get(node_cfg.node_id, 0.0)
            elapsed_sec = now_mono - last_write
            required_sec = node_cfg.mqtt_polling_interval_ms / 1000.0
            # 5% tolerance for asyncio.sleep jitter (same as influx throttle above).
            if elapsed_sec < required_sec * 0.95:
                should_write_mqtt_pub = False
            else:
                self._last_mqtt_pub_write_time[node_cfg.node_id] = now_mono
                should_write_mqtt_pub = True

        # Expand complex values (arrays, structs, enums) into flat scalars.
        # Scalar nodes return [(node_cfg.name, value)] — zero overhead.
        storage_tasks = []
        for exp_name, exp_val in expand_value(node_cfg, value):
            if not needs_aggregation and slow_sink_due:
                if self.csv_writer:
                    storage_tasks.append(
                        self.csv_writer.update_polling(
                            node_cfg.node_id, exp_name, ts_str, exp_val, quality
                        )
                    )
                if self.db_writer:
                    storage_tasks.append(
                        self.db_writer.add(exp_name, exp_val, ts_str, quality)
                    )
            if self.influx_writer and should_write_influx:
                storage_tasks.append(
                    self.influx_writer.add(exp_name, exp_val, ts_str, quality, mode="polling")
                )
            if self.thrift_writer and slow_sink_due:
                storage_tasks.append(
                    self.thrift_writer.add(exp_name, exp_val, ts_str, quality, mode="polling")
                )
            if self.mqtt_pub_writer and should_write_mqtt_pub:
                storage_tasks.append(
                    self.mqtt_pub_writer.add(exp_name, exp_val, ts_str, quality, mode="polling")
                )

        if storage_tasks:
            try:
                await asyncio.gather(*storage_tasks)
            except Exception as e:
                self.logger.error(f"[POLL] Storage error for {node_cfg.name}: {e}")

"""
app.py
Main Application class – wires all components together and manages
the full lifecycle: startup, background tasks, graceful shutdown.

Also contains:
  heartbeat_task()     – periodic log + ups calculation
  run_with_watchdog()  – optional restart loop (prefer systemd / Docker instead)
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import logging
import signal
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional

from config.loader import AppConfig
from core import windows_signals
from core.enums import ConnectionState
from core.logging_manager import LogManager
from core.metrics import Metrics
from core.systemd_notify import sd_notifier
from core.utils import VERSION, BUILD_DATE

from writers.csv_writer import CSVWriter
from writers.database import DatabaseWriter
from writers.influxdb import InfluxDBWriter
from writers.thrift import ThriftWriter
from writers.mqtt_publisher import MQTTPublisherWriter

from api.rest import RESTServer
from api.json_exporter import JsonFileExporter
from clients.opcua.connection import opcua_connection_loop
from clients.siemens.connection import siemens_connection_loop
from clients.modbus.connection import modbus_connection_loop
from clients.mqtt.connection import mqtt_connection_loop


async def systemd_watchdog_task(interval_sec: float, logger: logging.Logger) -> None:
    """Send WATCHDOG=1 pings to systemd at the resolved cadence.

    The caller is responsible for verifying systemd is reachable and for
    resolving the cadence — this task never returns early.  Returning
    cleanly would let asyncio.wait(FIRST_COMPLETED) interpret it as a
    finished worker and shut the whole application down.
    """
    logger.info(f"systemd watchdog: pinging every {interval_sec:.1f}s")
    while True:
        sd_notifier.watchdog()
        await asyncio.sleep(interval_sec)


def _resolve_systemd_watchdog(
    mode: str,
    override_interval_sec: float,
    logger: logging.Logger,
) -> Optional[float]:
    """Decide whether to schedule the watchdog task and at what cadence.

    Returns the ping interval in seconds, or None to skip scheduling.

    mode:
      "auto"     – ping iff $NOTIFY_SOCKET and $WATCHDOG_USEC are set
      "enabled"  – force on; fail with a warning if the env vars are missing
      "disabled" – never schedule
    """
    if mode == "disabled":
        logger.info("systemd watchdog: disabled by config")
        return None

    if not sd_notifier.enabled:
        if mode == "enabled":
            logger.warning(
                "systemd watchdog: forced on by config but $NOTIFY_SOCKET is not set "
                "(are we running under systemd with Type=notify?) — skipping"
            )
        else:
            logger.info("systemd watchdog: $NOTIFY_SOCKET not set, not scheduling task")
        return None

    if override_interval_sec > 0:
        return float(override_interval_sec)

    auto_interval = sd_notifier.watchdog_interval_sec
    if auto_interval is None or auto_interval <= 0:
        logger.info(
            "systemd watchdog: $NOTIFY_SOCKET present but WatchdogSec= is not set "
            "in the unit file — pings disabled. Set WatchdogSec=90 (or similar) "
            "or override health.systemd_watchdog_interval_sec in config.json"
        )
        return None

    return auto_interval


async def heartbeat_task(
    metrics: Metrics,
    interval_sec: int,
    logger: logging.Logger,
    misconfigurations: Optional[List[str]] = None,
) -> None:
    """
    Periodic heartbeat logging and updates-per-second calculation.

    Re-emits each entry in `misconfigurations` as a WARNING on every
    heartbeat. Catches the case where a writer was configured with
    enabled=true but silently disabled at startup (e.g. missing optional
    dependency) — the original ERROR scrolls off quickly, so a periodic
    reminder makes the misconfiguration visible to operators and dashboards.
    """
    last_updates = 0
    last_time = time.monotonic()
    prune_counter = 0
    while True:
        await asyncio.sleep(interval_sec)
        now = time.monotonic()
        elapsed = now - last_time
        updates = metrics.total_updates - last_updates
        metrics.updates_per_second = updates / elapsed if elapsed > 0 else 0
        metrics.last_heartbeat = datetime.now(timezone.utc)
        logger.info(
            f"♥ Heartbeat | State: {metrics.connection_state.value} | "
            f"Updates: {updates} ({metrics.updates_per_second:.1f}/s) | "
            f"Queue: {metrics.db_queue_size} | "
            f"Errors/h: {metrics.errors_last_hour}"
        )
        if misconfigurations:
            for msg in misconfigurations:
                logger.warning(f"[CONFIG] {msg}")
        # Prune stale per-node entries roughly hourly so browse-discovered
        # children that disappear don't accumulate forever in Metrics.
        prune_counter += interval_sec
        if prune_counter >= 3600:
            prune_counter = 0
            removed = metrics.prune_stale_nodes(max_age_seconds=86400)
            if removed:
                logger.info(f"Pruned {removed} stale node entries (>24h since last update)")
        last_updates = metrics.total_updates
        last_time = now


class Application:
    """Main application with graceful shutdown."""

    def __init__(
        self,
        config_path: str = "config.json",
        nodes_path: str = "opc_nodes.json",
        service_mode: bool = False,
    ):
        self.config = AppConfig.from_files(config_path, nodes_path)
        self.service_mode = service_mode
        self.shutdown_event = asyncio.Event()
        # Set at the very end of _shutdown(); released so the Win32
        # console-control handler thread can return and let Windows
        # finish tearing the process down without TerminateProcess.
        self._shutdown_complete = threading.Event()
        self.tasks: List[asyncio.Task] = []
        # Populated in run() after writer initialisation. Each entry is
        # re-logged once per heartbeat so a writer that was silently
        # disabled by a missing optional dependency stays visible in logs.
        self._misconfigurations: List[str] = []

        # Components (initialized in run())
        self.log_manager: Optional[LogManager] = None
        self.metrics: Optional[Metrics] = None
        self.csv_writer: Optional[CSVWriter] = None
        self.db_writer: Optional[DatabaseWriter] = None
        self.influx_writer: Optional[InfluxDBWriter] = None
        self.thrift_writer: Optional[ThriftWriter] = None
        self.mqtt_pub_writer: Optional[MQTTPublisherWriter] = None
        self.json_exporter: Optional[JsonFileExporter] = None
        self.rest_server: Optional[RESTServer] = None

    @property
    def logger(self) -> logging.Logger:
        return self.log_manager.logger if self.log_manager else logging.getLogger("opcua")

    def _setup_signals(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(
                sig,
                lambda s=sig: asyncio.create_task(self._signal_handler(s))
            )

    async def _signal_handler(self, sig: signal.Signals) -> None:
        self.logger.info(f"Received signal {sig.name}, initiating shutdown...")
        self.shutdown_event.set()

    async def run(self) -> None:
        """Run the application."""
        # Cap the asyncio default ThreadPoolExecutor. The Thrift writer holds a
        # threading lock around its synchronous client calls, so extra workers
        # only queue against it without buying parallelism. snap7, pymodbus
        # sync calls, and the InfluxDB write client share this pool too — 4
        # is enough for them and keeps thread/context-switch overhead low on
        # constrained ARM devices.
        asyncio.get_running_loop().set_default_executor(
            concurrent.futures.ThreadPoolExecutor(
                max_workers=4, thread_name_prefix="app"
            )
        )

        console_level = logging.INFO if self.config.opcua.log_values_to_console else logging.WARNING
        self.log_manager = LogManager(
            self.config.logging,
            console_level=console_level,
            console=not self.service_mode,
        )
        self.log_manager.apply_daily_level()
        logger = self.logger
        if self.service_mode:
            logger.info("Running in service mode (no console handler, no watchdog wrapper)")

        logger.info("=" * 70)
        logger.info(f"OPC-UA Client v{VERSION}  (built {BUILD_DATE})")
        for srv in self.config.opcua.servers:
            srv_node_count = len(self.config.nodes_by_server.get(srv.server_id, []))
            logger.info(f"OPC-UA Server [{srv.server_id}]: {srv.server_url} ({srv_node_count} nodes)")
        logger.info(f"Total nodes: {len(self.config.nodes)}")
        logger.info(
            f"Storage: CSV={'ON' if self.config.csv.enabled else 'OFF'}, "
            f"SQLite={'ON' if self.config.database.enabled else 'OFF'}, "
            f"InfluxDB={'ON' if self.config.influxdb.enabled else 'OFF'}, "
            f"Thrift={'ON' if self.config.thrift.enabled else 'OFF'}, "
            f"MQTT-Pub={'ON' if self.config.mqtt_publisher.enabled else 'OFF'}, "
            f"HealthJSON={'ON' if self.config.health.json_export_enabled else 'OFF'}"
        )
        logger.info(
            f"Protocols: OPC-UA=ON, "
            f"Siemens/S7={'ON (' + str(len(self.config.siemens_nodes)) + ' tags)' if self.config.siemens.enabled else 'OFF'}, "
            f"Modbus={'ON' if self.config.modbus.enabled else 'OFF'}, "
            f"MQTT={'ON' if self.config.mqtt.enabled else 'OFF'}"
        )
        logger.info("=" * 70)

        self.metrics = Metrics()

        if self.config.csv.enabled:
            self.csv_writer = CSVWriter(self.config.csv, self.metrics, logger)
            logger.info(f"CSV output directory: {Path(self.config.csv.file).parent}")

        if self.config.database.enabled:
            self.db_writer = DatabaseWriter(self.config.database, self.metrics, logger)
            await self.db_writer.initialize()
            logger.info(f"SQLite Database: {self.config.database.file}")

        if self.config.influxdb.enabled:
            self.influx_writer = InfluxDBWriter(self.config.influxdb, self.metrics, logger)
            await self.influx_writer.initialize()
            logger.info(f"InfluxDB: {self.config.influxdb.url} -> {self.config.influxdb.bucket}")

        if self.config.mqtt_publisher.enabled:
            try:
                self.mqtt_pub_writer = MQTTPublisherWriter(
                    self.config.mqtt_publisher, self.metrics, logger
                )
                await self.mqtt_pub_writer.initialize()
            except ImportError as exc:
                logger.error(
                    f"[MQTT-PUB] Disabled due to missing dependency: {exc}\n"
                    "  The rest of the application will continue without MQTT publish."
                )
                self.mqtt_pub_writer = None

        if self.config.thrift.enabled:
            try:
                self.thrift_writer = ThriftWriter(self.config.thrift, self.metrics, logger)
                # Unix mode: connect must wait for the agent's OnSystemRegistered
                # notification (handled by reconnect_loop_task gated on
                # _agent_ready_event). For tcp / tls / pipe: connect immediately.
                if self.config.thrift.transport.lower() != "unix":
                    await self.thrift_writer.connect()
            except ImportError as exc:
                logger.error(
                    f"[Thrift] Disabled due to missing dependency: {exc}\n"
                    "  The rest of the application will continue without Thrift."
                )
                self.thrift_writer = None
            except Exception as exc:
                logger.error(
                    f"[Thrift] Initialisation failed: {exc}\n"
                    "  The rest of the application will continue without Thrift."
                )
                self.thrift_writer = None
            if self.thrift_writer:
                is_unix = self.config.thrift.transport.lower() == "unix"
                target = (
                    f"notify={self.config.thrift.notify_socket_path} "
                    f"data={self.config.thrift.unix_socket_path}"
                    if is_unix else
                    f"{self.config.thrift.host}:{self.config.thrift.port}"
                )
                logger.info(f"Thrift: transport={self.config.thrift.transport} | {target}")

        # Capture writers that were configured but silently disabled by a
        # missing optional dependency. The startup ERROR for each one
        # scrolls off; the heartbeat re-emits these as WARNING so the
        # misconfiguration stays visible in any log dashboard.
        if self.config.mqtt_publisher.enabled and self.mqtt_pub_writer is None:
            self._misconfigurations.append(
                "mqtt_publisher.enabled=true but writer is disabled — "
                "install the missing dependency:  pip install aiomqtt"
            )
        if self.config.thrift.enabled and self.thrift_writer is None:
            self._misconfigurations.append(
                "thrift.enabled=true but writer is disabled — check the "
                "startup ERROR for the cause (missing dependency or initialisation failure)"
            )

        if self.config.health.json_export_enabled:
            self.json_exporter = JsonFileExporter(
                self.config.health,
                self.metrics,
                self.config.nodes,
                self.csv_writer,
                self.db_writer,
                self.influx_writer,
                self.mqtt_pub_writer,
                logger,
            )
            logger.info(
                f"JSON file export: {self.config.health.json_export_dir} "
                f"(every {self.config.health.json_export_interval_sec}s)"
            )

        self.rest_server = RESTServer(
            self.config.rest,
            self.config.health,
            self.metrics,
            self.csv_writer,
            self.db_writer,
            self.influx_writer,
            self.mqtt_pub_writer,
            self.config.nodes,
            logger,
        )
        await self.rest_server.start()

        try:
            self._setup_signals()
        except NotImplementedError:
            logger.warning("Signal handlers not supported on this platform")

        # Windows: translate CTRL_CLOSE / LOGOFF / SHUTDOWN console events
        # into a graceful shutdown so closing the terminal (e.g. VS Code
        # integrated terminal tab) flushes writers instead of leaving the
        # Axeda agent to log "TConnectedClient died: SSL_read ... forcibly
        # closed". No-op on non-Windows platforms.
        # Skipped under --service: there is no console under SCM, and
        # SetConsoleCtrlHandler would be a wasted syscall (or worse, fail).
        if not self.service_mode:
            windows_signals.install(
                asyncio.get_running_loop(),
                self.shutdown_event,
                self._shutdown_complete,
                logger,
            )

        # Background tasks
        self.tasks = [
            asyncio.create_task(self.log_manager.daily_level_task(), name="log_level"),
        ]

        # One connection task per configured OPC-UA server
        for srv in self.config.opcua.servers:
            server_nodes = self.config.nodes_by_server.get(srv.server_id, [])
            self.tasks.append(asyncio.create_task(
                opcua_connection_loop(
                    srv,
                    server_nodes,
                    self.csv_writer,
                    self.db_writer,
                    self.influx_writer,
                    self.thrift_writer,
                    self.mqtt_pub_writer,
                    self.metrics,
                    logger.getChild(f"opcua.{srv.server_id}"),
                    self.shutdown_event,
                ),
                name=f"opcua_{srv.server_id}",
            ))

        self.tasks += [
            asyncio.create_task(
                heartbeat_task(
                    self.metrics,
                    self.config.health.heartbeat_interval_sec,
                    logger,
                    misconfigurations=self._misconfigurations,
                ),
                name="heartbeat",
            ),
        ]

        if self.config.siemens.enabled:
            self.tasks.append(asyncio.create_task(
                siemens_connection_loop(
                    self.config,
                    self.csv_writer,
                    self.db_writer,
                    self.influx_writer,
                    self.thrift_writer,
                    self.mqtt_pub_writer,
                    self.metrics,
                    logger,
                    self.shutdown_event,
                ),
                name="siemens",
            ))
            logger.info(
                f"Siemens S7: {self.config.siemens.host} "
                f"rack={self.config.siemens.rack} slot={self.config.siemens.slot} "
                f"({len(self.config.siemens_nodes)} tags)"
            )

        if self.config.modbus.enabled:
            self.tasks.append(asyncio.create_task(
                modbus_connection_loop(
                    self.config,
                    self.csv_writer,
                    self.db_writer,
                    self.influx_writer,
                    self.thrift_writer,
                    self.mqtt_pub_writer,
                    self.metrics,
                    logger,
                    self.shutdown_event,
                ),
                name="modbus",
            ))
            logger.info(
                f"Modbus TCP: {self.config.modbus.host}:{self.config.modbus.port} "
                f"slave={self.config.modbus.slave_id} "
                f"tags_file={self.config.modbus.tags_file}"
            )

        if self.config.mqtt.enabled:
            self.tasks.append(asyncio.create_task(
                mqtt_connection_loop(
                    self.config,
                    self.csv_writer,
                    self.db_writer,
                    self.influx_writer,
                    self.thrift_writer,
                    self.mqtt_pub_writer,
                    self.metrics,
                    logger,
                    self.shutdown_event,
                ),
                name="mqtt",
            ))
            logger.info(
                f"MQTT: {self.config.mqtt.host}:{self.config.mqtt.port} "
                f"tags_file={self.config.mqtt.tags_file}"
            )

        if self.csv_writer:
            self.tasks.append(asyncio.create_task(self.csv_writer.auto_flush_task(), name="csv_flush"))

        if self.db_writer:
            self.tasks.append(asyncio.create_task(self.db_writer.auto_flush_task(), name="db_flush"))
            if self.config.database.daily_tables:
                self.tasks.append(asyncio.create_task(self.db_writer.cleanup_task(), name="db_cleanup"))

        if self.influx_writer:
            self.tasks.append(asyncio.create_task(self.influx_writer.auto_flush_task(), name="influx_flush"))

        if self.mqtt_pub_writer:
            self.tasks.append(asyncio.create_task(
                self.mqtt_pub_writer.auto_flush_task(), name="mqtt_pub_flush"
            ))

        if self.thrift_writer:
            # Unix mode only: notification_server_task MUST be started first so
            # the socket is bound before the agent tries to connect on startup.
            # Don't schedule it for tls/tcp/pipe — the task early-returns and
            # asyncio.wait(FIRST_COMPLETED) would treat that as a shutdown signal.
            if self.config.thrift.transport.lower() == "unix":
                self.tasks.append(asyncio.create_task(
                    self.thrift_writer.notification_server_task(), name="thrift_notify"
                ))
            self.tasks.append(asyncio.create_task(self.thrift_writer.reconnect_loop_task(), name="thrift_reconnect"))
            self.tasks.append(asyncio.create_task(self.thrift_writer.auto_flush_task(), name="thrift_flush"))
            self.tasks.append(asyncio.create_task(
                self.thrift_writer.connection_watchdog_task(), name="thrift_watchdog"
            ))

        if self.json_exporter:
            self.tasks.append(asyncio.create_task(self.json_exporter.auto_export_task(), name="json_export"))

        # systemd watchdog ping. Only schedule when systemd is actually present
        # AND the user hasn't disabled it. Scheduling a task that returns
        # immediately would let asyncio.wait(FIRST_COMPLETED) treat the clean
        # return as a worker exit and shut the entire application down.
        watchdog_interval = _resolve_systemd_watchdog(
            self.config.health.systemd_watchdog_mode,
            self.config.health.systemd_watchdog_interval_sec,
            logger,
        )
        if watchdog_interval is not None:
            self.tasks.append(asyncio.create_task(
                systemd_watchdog_task(watchdog_interval, logger),
                name="systemd_watchdog",
            ))

        logger.info(f"Started {len(self.tasks)} background tasks")

        # Tell systemd the service is ready. For Type=notify units, this is
        # what flips the unit state to "active" — without it, systemd thinks
        # the service is still starting and will time out (TimeoutStartSec).
        # Skip when the user explicitly disabled the integration — they may
        # be running under systemd Type=simple and don't want any notify
        # traffic.
        if self.config.health.systemd_watchdog_mode != "disabled":
            sd_notifier.ready()
            sd_notifier.status(
                f"Running v{VERSION} | {len(self.tasks)} tasks | "
                f"{len(self.config.nodes)} OPC-UA nodes"
            )

        try:
            done, pending = await asyncio.wait(self.tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                exc = task.exception()
                if exc is not None:
                    logger.error(
                        f"Task {task.get_name()} failed: {type(exc).__name__}: {exc}",
                        exc_info=exc,
                    )
                else:
                    logger.warning(
                        f"Task {task.get_name()} returned cleanly — triggering shutdown"
                    )
                self.shutdown_event.set()
        except asyncio.CancelledError:
            logger.info("Application cancelled")

        await self._shutdown()

    async def _shutdown(self) -> None:
        """Graceful shutdown."""
        logger = self.logger
        logger.info("Shutting down...")
        if self.config.health.systemd_watchdog_mode != "disabled":
            sd_notifier.stopping()

        for task in self.tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)

        if self.rest_server:
            await self.rest_server.stop()

        if self.csv_writer:
            await self.csv_writer.flush()
            logger.info("CSV flushed")

        if self.db_writer:
            _max_flush_attempts = 5
            for _attempt in range(_max_flush_attempts):
                if not self.db_writer._queue:
                    break
                written = await self.db_writer.flush()
                if written == 0:
                    # flush failed and re-queued — stop draining to avoid infinite loop
                    logger.warning(
                        f"SQLite flush failed on shutdown attempt {_attempt + 1}/"
                        f"{_max_flush_attempts}; "
                        f"{len(self.db_writer._queue)} record(s) may be lost"
                    )
                    break
            await self.db_writer.close()
            logger.info("SQLite database flushed and closed")

        if self.influx_writer:
            while self.influx_writer._queue:
                await self.influx_writer.flush()
            await self.influx_writer.close()
            logger.info("InfluxDB flushed and closed")

        if self.mqtt_pub_writer:
            if self.mqtt_pub_writer._connected:
                while self.mqtt_pub_writer._queue:
                    if await self.mqtt_pub_writer.flush() == 0:
                        break   # broker unreachable; stop draining
            elif self.mqtt_pub_writer._queue:
                logger.info(
                    f"MQTT-Pub: broker unreachable, discarding "
                    f"{len(self.mqtt_pub_writer._queue)} queued message(s)"
                )
            await self.mqtt_pub_writer.close()
            logger.info("MQTT publisher closed")

        if self.thrift_writer:
            if self.thrift_writer._connected:
                for _attempt in range(5):
                    if not self.thrift_writer._queue:
                        break
                    if await self.thrift_writer.flush() == 0:
                        break
            elif self.thrift_writer._queue:
                logger.info(
                    f"Thrift: server unreachable, discarding "
                    f"{len(self.thrift_writer._queue)} queued item(s)"
                )
            await self.thrift_writer.close()
            logger.info("Thrift closed")

        logger.info("Shutdown complete")
        # Release the Win32 console-control handler thread (if any) so it
        # can return and let Windows finish process teardown cleanly.
        self._shutdown_complete.set()


def run_with_watchdog(config_path: str = "config.json", nodes_path: str = "opc_nodes.json") -> None:
    """
    Run application with automatic restart on failure.
    Prefer systemd / Docker restart policies in production.
    """
    restart_times: List[datetime] = []
    max_restarts_per_hour = 10

    while True:
        try:
            print(f"\n{'=' * 70}")
            print(f"OPC-UA Client v{VERSION}  (built {BUILD_DATE})")
            print(f"{'=' * 70}\n")
            app = Application(config_path, nodes_path)
            asyncio.run(app.run())
            print("\nNormal termination")
            break
        except KeyboardInterrupt:
            print("\nTerminated by user")
            break
        except Exception as e:
            now = datetime.now()
            restart_times = [t for t in restart_times if (now - t).total_seconds() < 3600]
            restart_times.append(now)
            print(f"\n{'!' * 70}\nERROR: {type(e).__name__}: {e}")
            print(f"Restarts in last hour: {len(restart_times)}\n{'!' * 70}\n")
            if len(restart_times) >= max_restarts_per_hour:
                print(f"⚠ Too many restarts ({max_restarts_per_hour}/hour) - stopping")
                import sys
                sys.exit(1)
            print("Restarting in 10s...")
            time.sleep(10)

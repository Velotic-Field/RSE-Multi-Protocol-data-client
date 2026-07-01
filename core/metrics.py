"""
core/metrics.py
Application metrics dataclass used across all components.
"""

from __future__ import annotations

import os
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

from core.enums import ConnectionState
from core.utils import VERSION, BUILD_DATE

# Optional dependency — psutil exposes RSS, CPU, FDs, threads.
# If absent, the process-level metrics simply return None instead of failing.
try:
    import psutil
    _PSUTIL_PROC = psutil.Process(os.getpid())
    _PSUTIL_AVAILABLE = True
except ImportError:
    psutil = None
    _PSUTIL_PROC = None
    _PSUTIL_AVAILABLE = False


@dataclass
class Metrics:
    """Application metrics for monitoring."""

    # Timestamps
    start_time: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    last_data_time: Optional[datetime] = None
    last_heartbeat: Optional[datetime] = None

    # Counters
    total_updates: int = 0
    total_db_inserts: int = 0
    total_csv_writes: int = 0

    # Connection tracking
    reconnect_count: int = 0
    connection_lost_count: int = 0
    connection_state: ConnectionState = ConnectionState.DISCONNECTED

    # Performance
    updates_per_second: float = 0.0
    db_queue_size: int = 0
    db_queue_high_watermark: int = 0

    # Per-node tracking
    node_last_update: Dict[str, datetime] = field(default_factory=dict)
    node_last_value: Dict[str, Any] = field(default_factory=dict)
    node_update_count: Dict[str, int] = field(default_factory=dict)

    # Error tracking
    errors_last_hour: int = 0
    _error_times: deque = field(default_factory=lambda: deque(maxlen=1000))

    def record_update(self, node_id: str, value: Any, timestamp: datetime) -> None:
        """Record a data update."""
        self.total_updates += 1
        self.last_data_time = timestamp
        self.node_last_update[node_id] = timestamp
        self.node_last_value[node_id] = value
        self.node_update_count[node_id] = self.node_update_count.get(node_id, 0) + 1

    def record_error(self) -> None:
        """Record an error occurrence."""
        now = datetime.now(timezone.utc)
        cutoff = now - timedelta(hours=1)
        # Drop entries that fell out of the 1-hour window from the left,
        # then count = len. Amortized O(1) per call vs the previous O(n) scan.
        while self._error_times and self._error_times[0] <= cutoff:
            self._error_times.popleft()
        self._error_times.append(now)
        self.errors_last_hour = len(self._error_times)

    def update_queue_size(self, size: int) -> None:
        """Update queue metrics."""
        self.db_queue_size = size
        if size > self.db_queue_high_watermark:
            self.db_queue_high_watermark = size

    def prune_stale_nodes(self, max_age_seconds: int = 86400) -> int:
        """Drop per-node entries older than max_age_seconds.

        Keeps node_last_update / node_last_value / node_update_count from
        growing unboundedly when browse_children=True discovers transient
        Object children that disappear on later reconnects. Without this,
        a server that adds and removes tags daily would leak ~one node-entry
        per cycle indefinitely.
        Returns the count of pruned entries.
        """
        if not self.node_last_update:
            return 0
        cutoff = datetime.now(timezone.utc) - timedelta(seconds=max_age_seconds)
        stale = [nid for nid, ts in self.node_last_update.items() if ts < cutoff]
        for nid in stale:
            self.node_last_update.pop(nid, None)
            self.node_last_value.pop(nid, None)
            self.node_update_count.pop(nid, None)
        return len(stale)

    @property
    def uptime_seconds(self) -> float:
        return (datetime.now(timezone.utc) - self.start_time).total_seconds()

    @property
    def data_age_seconds(self) -> Optional[float]:
        if self.last_data_time is None:
            return None
        return (datetime.now(timezone.utc) - self.last_data_time).total_seconds()

    def is_healthy(self, timeout_sec: int) -> bool:
        """Check if data is fresh."""
        age = self.data_age_seconds
        return age is not None and age < timeout_sec

    def get_process_stats(self) -> Dict[str, Any]:
        """Process-level metrics via psutil — RSS, CPU, FDs, threads.

        Returns a dict of None values when psutil is not installed so the
        REST endpoint keeps a stable schema. The first CPU% reading after
        startup is always 0.0 (psutil semantic); subsequent calls are real.
        Catches all psutil errors so a transient /proc read failure never
        breaks /metrics.
        """
        if not _PSUTIL_AVAILABLE or _PSUTIL_PROC is None:
            return {
                "rss_bytes": None,
                "rss_mb": None,
                "vms_bytes": None,
                "cpu_percent": None,
                "num_threads": None,
                "num_fds": None,
                "psutil_available": False,
            }
        try:
            mem = _PSUTIL_PROC.memory_info()
            stats: Dict[str, Any] = {
                "rss_bytes": mem.rss,
                "rss_mb": round(mem.rss / 1024 / 1024, 2),
                "vms_bytes": mem.vms,
                # interval=None → non-blocking; first call returns 0.0, then deltas
                "cpu_percent": _PSUTIL_PROC.cpu_percent(interval=None),
                "num_threads": _PSUTIL_PROC.num_threads(),
                "psutil_available": True,
            }
            # num_fds is POSIX-only; on Windows use num_handles
            try:
                stats["num_fds"] = _PSUTIL_PROC.num_fds()
            except (AttributeError, NotImplementedError):
                try:
                    stats["num_fds"] = _PSUTIL_PROC.num_handles()
                except Exception:
                    stats["num_fds"] = None
            return stats
        except Exception:
            return {
                "rss_bytes": None,
                "rss_mb": None,
                "vms_bytes": None,
                "cpu_percent": None,
                "num_threads": None,
                "num_fds": None,
                "psutil_available": True,
                "error": "process stats read failed",
            }

    def to_dict(self, timeout_sec: int) -> Dict[str, Any]:
        """Export as dictionary for REST API."""
        return {
            "status": "OK" if self.is_healthy(timeout_sec) else "ERROR",
            "version": VERSION,
            "build_date": BUILD_DATE,
            "uptime_seconds": round(self.uptime_seconds, 2),
            "connection_state": self.connection_state.value,
            "last_data_time": self.last_data_time.isoformat() if self.last_data_time else None,
            "data_age_seconds": round(self.data_age_seconds, 2) if self.data_age_seconds else None,
            "total_updates": self.total_updates,
            "updates_per_second": round(self.updates_per_second, 2),
            "reconnects": self.reconnect_count,
            "connection_losses": self.connection_lost_count,
            "errors_last_hour": self.errors_last_hour,
            "monitored_nodes": len(self.node_last_update),
            "db_queue_size": self.db_queue_size,
            "db_queue_high_watermark": self.db_queue_high_watermark,
            "total_db_inserts": self.total_db_inserts,
            "process": self.get_process_stats(),
        }

    def to_prometheus(self, timeout_sec: int) -> str:
        """Export as Prometheus metrics format."""
        lines = [
            f'# HELP opcua_up OPC-UA connection status (1=up, 0=down)',
            f'# TYPE opcua_up gauge',
            f'opcua_up {1 if self.is_healthy(timeout_sec) else 0}',
            f'# HELP opcua_uptime_seconds Application uptime',
            f'# TYPE opcua_uptime_seconds counter',
            f'opcua_uptime_seconds {self.uptime_seconds:.2f}',
            f'# HELP opcua_updates_total Total data updates received',
            f'# TYPE opcua_updates_total counter',
            f'opcua_updates_total {self.total_updates}',
            f'# HELP opcua_reconnects_total Total reconnection attempts',
            f'# TYPE opcua_reconnects_total counter',
            f'opcua_reconnects_total {self.reconnect_count}',
            f'# HELP opcua_db_queue_size Current database queue size',
            f'# TYPE opcua_db_queue_size gauge',
            f'opcua_db_queue_size {self.db_queue_size}',
            f'# HELP opcua_errors_last_hour Errors in last hour',
            f'# TYPE opcua_errors_last_hour gauge',
            f'opcua_errors_last_hour {self.errors_last_hour}',
        ]
        if self.data_age_seconds is not None:
            lines.extend([
                f'# HELP opcua_data_age_seconds Age of most recent data',
                f'# TYPE opcua_data_age_seconds gauge',
                f'opcua_data_age_seconds {self.data_age_seconds:.2f}',
            ])
        proc = self.get_process_stats()
        if proc.get("psutil_available"):
            if proc.get("rss_bytes") is not None:
                lines.extend([
                    '# HELP opcua_process_rss_bytes Resident set size of the gateway process',
                    '# TYPE opcua_process_rss_bytes gauge',
                    f'opcua_process_rss_bytes {proc["rss_bytes"]}',
                ])
            if proc.get("cpu_percent") is not None:
                lines.extend([
                    '# HELP opcua_process_cpu_percent CPU utilisation of the gateway process',
                    '# TYPE opcua_process_cpu_percent gauge',
                    f'opcua_process_cpu_percent {proc["cpu_percent"]:.2f}',
                ])
            if proc.get("num_threads") is not None:
                lines.extend([
                    '# HELP opcua_process_threads Thread count of the gateway process',
                    '# TYPE opcua_process_threads gauge',
                    f'opcua_process_threads {proc["num_threads"]}',
                ])
            if proc.get("num_fds") is not None:
                lines.extend([
                    '# HELP opcua_process_open_fds Open file descriptors / handles',
                    '# TYPE opcua_process_open_fds gauge',
                    f'opcua_process_open_fds {proc["num_fds"]}',
                ])
        return '\n'.join(lines) + '\n'

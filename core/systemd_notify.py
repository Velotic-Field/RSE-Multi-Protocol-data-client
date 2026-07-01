"""
core/systemd_notify.py
─────────────────────────────────────────────────────────────────────────────
Minimal sd_notify(3) implementation.  Talks to systemd over the UNIX
datagram socket named by the $NOTIFY_SOCKET environment variable.

Why not use python-systemd?
───────────────────────────
python-systemd is a C extension that wraps libsystemd.  On most embedded
gateways and minimal Docker images libsystemd is either absent or pulls in
50+ MB of glibc/libcap/libidn2/libcurl/etc dependencies.  Writing the
protocol by hand is ~30 lines and works on every Linux with systemd
present — no extra packages.

systemd unit file expected next to this service
────────────────────────────────────────────────
[Service]
Type=notify
NotifyAccess=main
ExecStart=/usr/bin/python /opt/plc-client/main.py
WatchdogSec=90              # systemd hard-kills the service if no ping for 90s
Restart=on-failure
RestartSec=10s

Usage from app.py
─────────────────
    from core.systemd_notify import sd_notifier
    sd_notifier.ready()                       # call once after startup
    sd_notifier.watchdog()                    # call from the heartbeat task
    sd_notifier.stopping()                    # call in _shutdown()
"""

from __future__ import annotations

import logging
import os
import socket
from typing import Optional

logger = logging.getLogger("opcua.systemd")


class SystemdNotifier:
    """Best-effort sd_notify(3) client.

    Silently no-ops when not running under systemd ($NOTIFY_SOCKET unset).
    All errors are caught — the gateway should never fail because the
    supervisor socket misbehaved.
    """

    def __init__(self) -> None:
        self.socket_path: Optional[str] = os.environ.get("NOTIFY_SOCKET")
        self._sock: Optional[socket.socket] = None
        self.watchdog_usec: Optional[int] = self._read_watchdog_usec()
        if self.enabled:
            try:
                self._sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
                logger.info(
                    f"systemd notify: socket={self.socket_path} "
                    f"watchdog_usec={self.watchdog_usec}"
                )
            except OSError as exc:
                logger.warning(f"systemd notify: socket creation failed: {exc}")
                self._sock = None

    @property
    def enabled(self) -> bool:
        return bool(self.socket_path)

    @staticmethod
    def _read_watchdog_usec() -> Optional[int]:
        """systemd publishes the configured WatchdogSec in WATCHDOG_USEC.

        Used to compute a safe ping interval (WATCHDOG_USEC / 2 is the
        recommended cadence per sd_watchdog_enabled(3)).
        """
        raw = os.environ.get("WATCHDOG_USEC")
        if not raw:
            return None
        try:
            return int(raw)
        except ValueError:
            return None

    @property
    def watchdog_interval_sec(self) -> Optional[float]:
        """Recommended ping cadence in seconds (half of the watchdog timeout).

        Returns None when systemd has not enabled the watchdog. The caller
        should fall back to a fixed cadence (e.g. heartbeat_interval_sec).
        """
        if self.watchdog_usec is None:
            return None
        # Half the configured window per sd_watchdog_enabled(3) recommendation.
        return self.watchdog_usec / 2_000_000.0

    def _send(self, message: str) -> None:
        if not self.enabled or self._sock is None:
            return
        try:
            # Abstract namespace socket support: leading "@" maps to "\0"
            path = self.socket_path
            if path.startswith("@"):
                path = "\0" + path[1:]
            self._sock.sendto(message.encode("utf-8"), path)
        except OSError as exc:
            # systemd sockets can vanish (manager restart, etc.) — keep the
            # gateway alive regardless.
            logger.debug(f"systemd notify send failed: {exc}")

    def ready(self) -> None:
        """Tell systemd the service has finished initialising.

        For Type=notify units, the unit is considered Active only after this
        call — Restart=on-failure starts the clock here.
        """
        self._send("READY=1\nSTATUS=Initialised, processing data")

    def watchdog(self) -> None:
        """Heartbeat — must be sent within WatchdogSec or systemd kills us."""
        self._send("WATCHDOG=1")

    def stopping(self) -> None:
        """Tell systemd we're winding down.

        Gives the supervisor an accurate state so it doesn't log a spurious
        "main process exited unexpectedly" entry on clean shutdown.
        """
        self._send("STOPPING=1\nSTATUS=Shutting down")

    def status(self, text: str) -> None:
        """Update the human-readable status string shown in `systemctl status`."""
        # Strip newlines — they're the framing delimiter and would corrupt
        # subsequent fields.
        clean = text.replace("\n", " ").replace("\r", " ")
        self._send(f"STATUS={clean}")

    def close(self) -> None:
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None


# Module-level singleton — instantiated once at import time.
sd_notifier = SystemdNotifier()

"""
core/logging_manager.py
Application logging with daily log-level adjustment.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path

from config.models import LoggingConfig


class LogManager:
    """Manages application logging with daily level adjustment."""

    def __init__(
        self,
        config: LoggingConfig,
        console_level: int = logging.WARNING,
        console: bool = True,
    ):
        self.config = config
        self._console_level = console_level
        self._console_enabled = console
        self._logger = self._setup()

    @property
    def logger(self) -> logging.Logger:
        return self._logger

    def _setup(self) -> logging.Logger:
        """Initialize logging."""
        log_path = Path(self.config.file)
        log_path.parent.mkdir(parents=True, exist_ok=True)

        logger = logging.getLogger("opcua")
        logger.setLevel(logging.DEBUG)
        logger.handlers.clear()

        fmt = logging.Formatter(
            "%(asctime)s | %(levelname)-8s | %(name)-20s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )

        fh = TimedRotatingFileHandler(
            self.config.file,
            when="midnight",
            backupCount=self.config.backup_count,
            encoding="utf-8",
        )
        fh.suffix = "%Y-%m-%d"
        fh.setFormatter(fmt)
        fh.setLevel(logging.DEBUG)

        logger.addHandler(fh)

        # Skip the console handler in service mode — there is no terminal
        # under systemd / Windows SCM, and service managers capture stderr
        # themselves (journald, NSSM AppStdout). Adding a StreamHandler
        # under SCM with no console attached would raise on first emit.
        if self._console_enabled:
            ch = logging.StreamHandler()
            ch.setLevel(self._console_level)
            ch.setFormatter(fmt)
            logger.addHandler(ch)

        return logger

    def set_console_level(self, level: int) -> None:
        """Change console handler log level."""
        for handler in self._logger.handlers:
            if isinstance(handler, logging.StreamHandler) and \
               not isinstance(handler, TimedRotatingFileHandler):
                handler.setLevel(level)
                self._logger.debug(f"Console level set to {logging.getLevelName(level)}")

    def apply_daily_level(self) -> None:
        """Apply day-specific log level."""
        weekday = datetime.now().strftime("%A").lower()
        level_name = self.config.daily_levels.get(
            weekday, self.config.default_level
        ).upper()
        level = getattr(logging, level_name, logging.INFO)
        for handler in self._logger.handlers:
            if isinstance(handler, TimedRotatingFileHandler):
                handler.setLevel(level)
        self._logger.info(f"Log level: {level_name}")

    async def daily_level_task(self) -> None:
        """Background task for daily log level adjustment.

        Wakes hourly to recompute. A 24-hour single sleep would oversleep if
        the wall clock jumps backwards (NTP step after extended downtime) and
        would also delay shutdown by up to a full day on a graceful cancel.
        Hourly checks add negligible overhead and self-correct any clock drift.
        """
        while True:
            self.apply_daily_level()
            now = datetime.now()
            next_midnight = (now + timedelta(days=1)).replace(
                hour=0, minute=0, second=5, microsecond=0
            )
            seconds_until_midnight = (next_midnight - now).total_seconds()
            # Cap at 3600s so the task is responsive to cancellation and self-heals
            # if the system clock is wound back.
            await asyncio.sleep(min(seconds_until_midnight, 3600.0))

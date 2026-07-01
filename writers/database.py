"""
writers/database.py
High-performance SQLite writer with WAL mode, batch inserts,
automatic table rotation, and daily cleanup.
"""

from __future__ import annotations

import asyncio
import logging
from collections import deque
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional

import aiosqlite

from config.models import DatabaseConfig
from core.metrics import Metrics
from core.utils import format_timestamp


class DatabaseWriter:
    """
    High-performance SQLite writer with:
    - WAL mode for concurrent reads during writes
    - Batch inserts with prepared statements
    - Backpressure handling
    - Automatic table rotation and cleanup
    """

    def __init__(self, config: DatabaseConfig, metrics: Metrics, logger: logging.Logger):
        self.config = config
        self.metrics = metrics
        self.logger = logger.getChild("db")

        self.db_path = Path(config.file)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)

        self._queue: deque = deque(maxlen=config.max_queue_size)
        self._lock = asyncio.Lock()
        self._current_table: Optional[str] = None
        self._initialized = False
        self._backpressure_warned = False
        # Persistent connection — opened in initialize(), closed in close().
        # Reusing one connection avoids 17,000+ open/close cycles per day and
        # ensures per-connection PRAGMAs (synchronous, cache_size, mmap_size)
        # are in effect for every flush, not just the initialisation call.
        self._db: Optional[aiosqlite.Connection] = None

    def _table_name(self, date: Optional[datetime] = None) -> str:
        if not self.config.daily_tables:
            return self.config.table_prefix
        date = date or datetime.now()
        return f"{self.config.table_prefix}_{date.strftime('%Y%m%d')}"

    async def initialize(self) -> None:
        """Open a persistent connection and apply optimisations."""
        self._db = await aiosqlite.connect(self.db_path)
        if self.config.wal_mode:
            await self._db.execute("PRAGMA journal_mode=WAL")
            self.logger.info("SQLite WAL mode enabled")
        await self._db.execute(f"PRAGMA synchronous={self.config.synchronous}")
        await self._db.execute(f"PRAGMA cache_size=-{self.config.cache_size_kb}")
        await self._db.execute("PRAGMA temp_store=MEMORY")
        await self._db.execute("PRAGMA mmap_size=268435456")
        await self._db.commit()

        self._current_table = self._table_name()
        await self._ensure_table(self._current_table)
        if self.config.daily_tables and self.config.retention_days > 0:
            await self._cleanup_old_tables()
        self._initialized = True
        self.logger.info(
            f"Database initialized: {self.db_path} "
            f"(WAL={self.config.wal_mode}, batch={self.config.batch_size})"
        )

    async def close(self) -> None:
        """Close the persistent database connection."""
        if self._db is not None:
            try:
                await self._db.close()
            except Exception:
                pass
            self._db = None
        self.logger.info("SQLite connection closed")

    async def _ensure_table(self, table_name: str) -> None:
        db = self._db
        if db is None:
            return
        if self.config.store_all_changes:
            await db.execute(f"""
                CREATE TABLE IF NOT EXISTS {table_name} (
                    id INTEGER PRIMARY KEY,
                    name TEXT NOT NULL,
                    value TEXT,
                    plc_timestamp TEXT NOT NULL,
                    quality TEXT NOT NULL,
                    insert_timestamp TEXT NOT NULL
                )
            """)
            await db.execute(f"""
                CREATE INDEX IF NOT EXISTS idx_{table_name}_name_ts
                ON {table_name}(name, plc_timestamp)
            """)
        else:
            await db.execute(f"""
                CREATE TABLE IF NOT EXISTS {table_name} (
                    name TEXT PRIMARY KEY,
                    value TEXT,
                    plc_timestamp TEXT NOT NULL,
                    quality TEXT NOT NULL,
                    update_timestamp TEXT NOT NULL
                )
            """)
        await db.commit()

    async def _get_tables(self) -> List[str]:
        db = self._db
        if db is None:
            return []
        async with db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE ?",
            (f"{self.config.table_prefix}%",)
        ) as cur:
            return [row[0] for row in await cur.fetchall()]

    async def _cleanup_old_tables(self) -> int:
        if not self.config.daily_tables or self._db is None:
            return 0
        cutoff = datetime.now() - timedelta(days=self.config.retention_days)
        current = self._table_name()
        deleted = 0
        db = self._db
        for table in await self._get_tables():
            if table == current:
                continue
            suffix = table.replace(f"{self.config.table_prefix}_", "")
            if len(suffix) != 8 or not suffix.isdigit():
                continue
            try:
                table_date = datetime.strptime(suffix, "%Y%m%d")
                if table_date < cutoff:
                    await db.execute(f"DROP TABLE IF EXISTS {table}")
                    deleted += 1
                    self.logger.info(f"Dropped old table: {table}")
            except ValueError:
                continue
        await db.commit()
        if deleted:
            self.logger.info(f"Cleanup complete: {deleted} tables removed")
        return deleted

    async def add(self, name: str, value: Any, plc_timestamp: str, quality: str) -> bool:
        """Add record to queue. Returns False if backpressure is active."""
        record = {
            "name": name,
            "value": str(value) if value is not None else None,
            "plc_timestamp": plc_timestamp,
            "quality": quality,
            "insert_timestamp": format_timestamp(),
        }
        if len(self._queue) >= self.config.max_queue_size:
            if not self._backpressure_warned:
                self.logger.warning(
                    f"Database queue full ({self.config.max_queue_size}), dropping oldest records"
                )
                self._backpressure_warned = True
            self.metrics.record_error()
        else:
            self._backpressure_warned = False
        self._queue.append(record)
        self.metrics.update_queue_size(len(self._queue))
        return len(self._queue) < self.config.max_queue_size

    async def flush(self) -> int:
        """Flush queue to database. Returns number of records written."""
        async with self._lock:
            if not self._queue or self._db is None:
                return 0
            new_table = self._table_name()
            if new_table != self._current_table:
                self.logger.info(f"Rotating to new table: {new_table}")
                await self._ensure_table(new_table)
                self._current_table = new_table
            batch = []
            while self._queue and len(batch) < self.config.batch_size:
                batch.append(self._queue.popleft())
            if not batch:
                return 0
            try:
                db = self._db
                if self.config.store_all_changes:
                    await db.executemany(
                        f"""INSERT INTO {self._current_table}
                            (name, value, plc_timestamp, quality, insert_timestamp)
                            VALUES (:name, :value, :plc_timestamp, :quality, :insert_timestamp)""",
                        batch
                    )
                else:
                    await db.executemany(
                        f"""INSERT OR REPLACE INTO {self._current_table}
                            (name, value, plc_timestamp, quality, update_timestamp)
                            VALUES (:name, :value, :plc_timestamp, :quality, :insert_timestamp)""",
                        batch
                    )
                await db.commit()
                count = len(batch)
                self.metrics.total_db_inserts += count
                self.metrics.update_queue_size(len(self._queue))
                self.logger.debug(f"Flushed {count} records to {self._current_table}")
                return count
            except Exception:
                self.logger.exception("Database flush failed")
                self.metrics.record_error()
                # Re-queue what fits; drop OLDEST of the failed batch on overflow
                # so newer records that arrived during flush are not silently lost.
                free = self.config.max_queue_size - len(self._queue)
                if free < len(batch):
                    dropped = len(batch) - free
                    self.logger.warning(
                        f"Database queue near capacity on retry; "
                        f"dropped {dropped} oldest unflushed record(s)"
                    )
                    batch = batch[dropped:]
                for record in reversed(batch):
                    self._queue.appendleft(record)
                return 0

    async def auto_flush_task(self) -> None:
        while True:
            await asyncio.sleep(self.config.flush_interval_sec)
            try:
                await self.flush()
            except Exception:
                self.logger.exception("Auto-flush error")

    async def cleanup_task(self) -> None:
        """Daily cleanup task — drops old tables and checkpoints the WAL.

        Sleeps in hourly chunks instead of one long sleep so the task is
        responsive to cancellation and self-heals from system-clock jumps.
        Without hourly polling, a clock step backwards (NTP recovery after
        long downtime) could delay cleanup by hours.
        """
        while True:
            try:
                try:
                    hour, minute = map(int, self.config.cleanup_time.split(":"))
                except ValueError:
                    hour, minute = 2, 0

                now = datetime.now()
                next_run = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
                if now >= next_run:
                    next_run += timedelta(days=1)
                wait = (next_run - now).total_seconds()
                self.logger.info(f"Next cleanup at {next_run.strftime('%Y-%m-%d %H:%M')}")

                # Hourly wake-ups: when next_run is reached, fall through to
                # the cleanup section. Otherwise re-check on the next tick.
                while wait > 0:
                    chunk = min(wait, 3600.0)
                    await asyncio.sleep(chunk)
                    wait = (next_run - datetime.now()).total_seconds()

                if self.config.daily_tables and self.config.retention_days > 0:
                    await self.flush()
                    await self._cleanup_old_tables()

                # SQLite WAL grows unbounded under sustained writes and only
                # auto-checkpoints when a reader notices the threshold. With
                # daily_tables=True the table rotation produces no read
                # activity on old tables, so the WAL can balloon to GBs on a
                # busy site. Force a TRUNCATE checkpoint to reset it.
                if self.config.wal_mode and self._db is not None:
                    try:
                        async with self._db.execute("PRAGMA wal_checkpoint(TRUNCATE)") as cur:
                            row = await cur.fetchone()
                        # row = (busy, log_frames, checkpointed_frames)
                        self.logger.info(f"WAL checkpoint(TRUNCATE) result: {tuple(row) if row else 'no result'}")
                    except Exception:
                        self.logger.exception("WAL checkpoint failed")
            except asyncio.CancelledError:
                raise
            except Exception:
                self.logger.exception("Cleanup task error")
                await asyncio.sleep(3600)

    async def get_stats(self) -> Dict[str, Any]:
        try:
            tables = await self._get_tables()
            current_count = 0
            if self._db is not None and self._current_table:
                async with self._db.execute(f"SELECT COUNT(*) FROM {self._current_table}") as cur:
                    row = await cur.fetchone()
                    current_count = row[0] if row else 0
            db_size = self.db_path.stat().st_size if self.db_path.exists() else 0
            return {
                "current_table": self._current_table,
                "current_table_records": current_count,
                "total_tables": len(tables),
                "queue_size": len(self._queue),
                "queue_high_watermark": self.metrics.db_queue_high_watermark,
                "total_inserts": self.metrics.total_db_inserts,
                "db_size_mb": round(db_size / 1024 / 1024, 2),
                "tables": tables,
            }
        except Exception as e:
            return {"error": str(e)}

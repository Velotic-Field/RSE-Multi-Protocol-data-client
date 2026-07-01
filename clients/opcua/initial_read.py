"""
clients/opcua/initial_read.py
Read all configured nodes once at startup to populate writers with
an initial snapshot before subscriptions/polling start delivering data.
"""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import Any, Dict, Optional, Tuple, TYPE_CHECKING

from config.models import NodeConfig
from core.enums import NodeMode
from core.utils import format_timestamp, get_status_code_name
from core.value_expander import expand_value

if TYPE_CHECKING:
    from asyncua import Client
    from writers.csv_writer import CSVWriter
    from writers.database import DatabaseWriter
    from writers.influxdb import InfluxDBWriter
    from writers.thrift import ThriftWriter
    from writers.mqtt_publisher import MQTTPublisherWriter


async def read_node_value(
    client: "Client",
    node_id: str,
    name: str,
    retry_count: int = 3,
    retry_delay_sec: float = 0.5,
) -> Tuple[str, Any, str, str]:
    """
    Read single node value with retry logic.
    Returns (name, value, timestamp, quality).

    Retries if read fails, quality is Bad, or value is None.
    """
    last_error = None
    for attempt in range(retry_count):
        try:
            node = client.get_node(node_id)
            dv = await node.read_data_value()
            quality = get_status_code_name(dv.StatusCode)

            if dv.StatusCode is not None and not dv.StatusCode.is_good():
                if attempt < retry_count - 1:
                    await asyncio.sleep(retry_delay_sec)
                    continue

            if dv.Value is None or dv.Value.Value is None:
                if attempt < retry_count - 1:
                    await asyncio.sleep(retry_delay_sec)
                    continue
                return (name, None, format_timestamp(), "Bad_NoData")

            ts = dv.SourceTimestamp
            if ts and ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            return (
                name,
                dv.Value.Value,
                format_timestamp(ts) if ts else format_timestamp(),
                quality,
            )
        except Exception as e:
            last_error = e
            if attempt < retry_count - 1:
                await asyncio.sleep(retry_delay_sec)

    return (name, None, format_timestamp(), "Bad_ReadFailed")


async def initial_read(
    client: "Client",
    nodes: Dict[str, NodeConfig],
    csv_writer: Optional["CSVWriter"],
    db_writer: Optional["DatabaseWriter"],
    influx_writer: Optional["InfluxDBWriter"],
    thrift_writer: Optional["ThriftWriter"],
    mqtt_pub_writer: Optional["MQTTPublisherWriter"],
    logger: logging.Logger,
) -> int:
    """Read all nodes initially. Returns number of successful reads."""
    logger.info(f"Initial read: {len(nodes)} nodes...")
    start = time.monotonic()

    tasks = [read_node_value(client, nid, cfg.name) for nid, cfg in nodes.items()]
    # Cap the total time so initial_read can never block startup forever even
    # if the server is partially responsive. Worst case per-node is 3 × 0.5s
    # retries; 30s is far more than enough for any realistic node count.
    try:
        raw_results = await asyncio.wait_for(
            asyncio.gather(*tasks, return_exceptions=True),
            timeout=30.0,
        )
    except asyncio.TimeoutError:
        logger.error("Initial read timed out after 30s — proceeding without snapshot")
        for t in tasks:
            if not t.done():
                t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        return 0
    results = []
    for (nid, cfg), r in zip(nodes.items(), raw_results):
        if isinstance(r, BaseException):
            logger.warning(f"Initial read exception for {cfg.name}: {type(r).__name__}: {r}")
            results.append((cfg.name, None, format_timestamp(), "Bad_ReadFailed"))
        else:
            results.append(r)

    success = 0
    storage_tasks = []
    for (nid, cfg), (name, value, ts_str, quality) in zip(nodes.items(), results):
        if quality != "Bad":
            success += 1
        mode_str = "subscription" if cfg.mode == NodeMode.SUBSCRIPTION else "polling"

        # Expand complex values (arrays, structs, enums) into flat scalars.
        # Scalar nodes return [(cfg.name, value)] with no overhead.
        for exp_name, exp_val in expand_value(cfg, value):
            if csv_writer:
                if cfg.mode == NodeMode.SUBSCRIPTION:
                    storage_tasks.append(
                        csv_writer.update_subscription(nid, exp_name, ts_str, exp_val, quality)
                    )
                else:
                    storage_tasks.append(
                        csv_writer.update_polling(nid, exp_name, ts_str, exp_val, quality)
                    )
            if db_writer:
                storage_tasks.append(db_writer.add(exp_name, exp_val, ts_str, quality))
            if influx_writer:
                storage_tasks.append(
                    influx_writer.add(exp_name, exp_val, ts_str, quality, mode=mode_str)
                )
            if thrift_writer:
                storage_tasks.append(
                    thrift_writer.add(exp_name, exp_val, ts_str, quality, mode=mode_str)
                )
            if mqtt_pub_writer:
                storage_tasks.append(
                    mqtt_pub_writer.add(exp_name, exp_val, ts_str, quality, mode=mode_str)
                )

    if storage_tasks:
        await asyncio.gather(*storage_tasks)

    # Immediate flush to disk/server
    if csv_writer:
        await csv_writer.flush()
    if db_writer:
        await db_writer.flush()
    if influx_writer:
        await influx_writer.flush()
    if thrift_writer:
        await thrift_writer.flush()
    if mqtt_pub_writer:
        await mqtt_pub_writer.flush()

    elapsed = time.monotonic() - start
    logger.info(f"Initial read: {success}/{len(nodes)} OK ({elapsed:.2f}s)")
    return success

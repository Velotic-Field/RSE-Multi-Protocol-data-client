"""
clients/opcua/connection.py
OPC-UA connection loop with automatic reconnection, security setup,
subscription management, and polling orchestration.
"""

from __future__ import annotations

import asyncio
import logging
from contextlib import suppress
from typing import Any, Dict, List, Optional, TYPE_CHECKING

from asyncua import Client, ua

from config.models import OpcuaServerConfig, NodeConfig
from core.enums import ConnectionState, AggregationType, DeadbandType, NodeMode
from core.aggregation import AggregationManager
from core.deadband import DeadbandFilter
from core.metrics import Metrics
from core.utils import make_timestamp_trigger_filter

from clients.opcua.subscription import SubscriptionHandler
from clients.opcua.polling import PollingManager
from clients.opcua.initial_read import initial_read

if TYPE_CHECKING:
    from writers.csv_writer import CSVWriter
    from writers.mqtt_publisher import MQTTPublisherWriter
    from writers.database import DatabaseWriter
    from writers.influxdb import InfluxDBWriter
    from writers.thrift import ThriftWriter


# ---------------------------------------------------------------------------
# Maps config.json "policy" string → asyncua security policy class.
# ua.SecurityPolicyType does NOT exist in asyncua — the correct API uses
# the concrete classes from asyncua.crypto.security_policies.
# ---------------------------------------------------------------------------
_POLICY_MAP: Dict[str, str] = {
    "Basic128Rsa15":         "SecurityPolicyBasic128Rsa15",
    "Basic256":              "SecurityPolicyBasic256",
    "Basic256Sha256":        "SecurityPolicyBasic256Sha256",
    "Aes128_Sha256_RsaOaep": "SecurityPolicyAes128Sha256RsaOaep",
    "Aes256_Sha256_RsaPss":  "SecurityPolicyAes256Sha256RsaPss",
}


async def apply_security(client: Client, security: Dict[str, Any], logger: logging.Logger) -> None:
    """Apply OPC-UA security settings to a client instance."""
    mode = security.get("mode", "none")

    if mode in ("username", "username_cert"):
        client.set_user(security["username"])
        client.set_password(security["password"])
        logger.info("Username authentication configured")

    if mode in ("cert", "username_cert"):
        try:
            from asyncua.crypto import security_policies as sp
            from asyncua.crypto.uacrypto import load_certificate as _load_cert
            from cryptography.x509 import SubjectAlternativeName, UniformResourceIdentifier

            policy_name  = security.get("policy",        "Basic256Sha256")
            sec_mode_str = security.get("security_mode", "SignAndEncrypt")
            client_cert  = security["client_cert"]
            client_key   = security["client_key"]

            # Step 1 — read ApplicationUri from cert SAN and set it on the client.
            # asyncua embeds client.application_uri in every Hello/CreateSession
            # message.  Kepware validates it matches the cert SAN URI exactly.
            cert = await _load_cert(client_cert)
            try:
                san      = cert.extensions.get_extension_for_class(SubjectAlternativeName)
                uri_list = san.value.get_values_for_type(UniformResourceIdentifier)
                if uri_list:
                    client.application_uri = uri_list[0]
                    logger.info(f"ApplicationUri → {client.application_uri}")
                else:
                    logger.warning("Client cert SAN has no URI — Kepware may reject connection")
            except Exception as e:
                logger.warning(f"Could not read cert SAN URI: {e}")

            # Step 2 — configure security using the official asyncua pattern.
            # Format: "Policy,Mode,cert,key"  (no server cert → asyncua auto-fetches
            # it from Kepware via a plain discovery connection, avoiding the Kepware
            # cert serial-number bug that breaks PEM loading).
            await client.set_security_string(
                f"{policy_name},{sec_mode_str},{client_cert},{client_key}"
            )
            logger.info(f"Security configured: {policy_name} / {sec_mode_str}")

        except (AttributeError, KeyError) as e:
            raise ValueError(f"Invalid security config: {e}") from e

    logger.info(f"Security mode: {mode}")


async def _browse_variable_children(
    client: "Client",
    node_id: str,
    parent_name: str,
    current_depth: int,
    max_depth: int,
    browse_filter: str,
    parent_cfg: NodeConfig,
    logger: logging.Logger,
) -> List[NodeConfig]:
    """Recursively discover Variable children of an OPC-UA Object node.

    Child NodeConfig entries inherit all settings from parent_cfg
    (mode, polling_interval_ms, deadband, aggregation, etc.) via
    dataclasses.replace() — only node_id, name, and the browse flags differ.

    Child names use dot notation: "<parent_name>.<BrowseName>" so they are
    consistent with multi-server qualified names ("server_id.TagName") and
    struct field names ("Struct.Field").
    """
    from dataclasses import replace as dc_replace

    children: List[NodeConfig] = []
    node = client.get_node(node_id)
    # refs=33 = HierarchicalReferences (includes HasComponent, Organizes, etc.)
    child_nodes = await node.get_children(refs=33)

    for child in child_nodes:
        try:
            node_class = await child.read_node_class()
        except Exception as exc:
            logger.debug(
                f"[BROWSE] Could not read node class for child of '{parent_name}': {exc}"
            )
            continue

        child_nid_str = child.nodeid.to_string()

        if node_class == ua.NodeClass.Variable:
            try:
                bn = await child.read_browse_name()
                child_name = f"{parent_name}.{bn.Name}"
            except Exception:
                child_name = f"{parent_name}.{child_nid_str}"

            child_cfg = dc_replace(
                parent_cfg,
                node_id=child_nid_str,
                name=child_name,
                browse_children=False,  # discovered children are concrete nodes
                browse_depth=1,
            )
            children.append(child_cfg)

        elif (
            node_class == ua.NodeClass.Object
            and browse_filter == "all"
            and current_depth < max_depth
        ):
            try:
                bn = await child.read_browse_name()
                object_name = f"{parent_name}.{bn.Name}"
            except Exception:
                object_name = f"{parent_name}.{child_nid_str}"

            sub = await _browse_variable_children(
                client, child_nid_str, object_name,
                current_depth + 1, max_depth, browse_filter, parent_cfg, logger,
            )
            children.extend(sub)

    return children


async def _expand_browse_nodes(
    client: "Client",
    nodes: List[NodeConfig],
    logger: logging.Logger,
) -> List[NodeConfig]:
    """Replace browse_children=True NodeConfig entries with their discovered
    Variable children.  Pass-through for all other nodes.

    Fast path: when no node has browse_children=True this function iterates
    the list once with a single bool check per node and returns it unchanged.

    On reconnect this is re-executed so address space changes (tags added or
    removed while disconnected) are picked up automatically.
    """
    result: List[NodeConfig] = []
    for cfg in nodes:
        if not cfg.browse_children:
            result.append(cfg)
            continue

        logger.info(
            f"[BROWSE] Expanding '{cfg.name}' ({cfg.node_id}), "
            f"depth={cfg.browse_depth}, filter={cfg.browse_filter}"
        )
        try:
            children = await _browse_variable_children(
                client, cfg.node_id, cfg.name,
                current_depth=1, max_depth=cfg.browse_depth,
                browse_filter=cfg.browse_filter,
                parent_cfg=cfg,
                logger=logger,
            )
            if children:
                logger.info(
                    f"[BROWSE] '{cfg.name}': discovered {len(children)} variable(s)"
                )
                result.extend(children)
            else:
                logger.warning(
                    f"[BROWSE] '{cfg.name}': no Variable children found — "
                    "keeping parent node as-is"
                )
                result.append(cfg)
        except Exception as exc:
            logger.error(
                f"[BROWSE] Failed to browse '{cfg.name}' ({cfg.node_id}): "
                f"{type(exc).__name__}: {exc} — keeping parent node"
            )
            result.append(cfg)

    return result


def _qualify_nodes(nodes: List[NodeConfig], server_id: str) -> List[NodeConfig]:
    """Prefix node names with the server_id for non-default servers.

    This ensures tag keys like ``poll:press_line.Temperature`` are unique
    across servers while the ``"default"`` server retains bare names for
    full backward compatibility.
    """
    if server_id == "default":
        return nodes
    from dataclasses import replace
    return [replace(n, name=f"{server_id}.{n.name}") for n in nodes]


async def opcua_connection_loop(
    server_cfg: OpcuaServerConfig,
    server_nodes: List[NodeConfig],
    csv_writer: Optional["CSVWriter"],
    db_writer: Optional["DatabaseWriter"],
    influx_writer: Optional["InfluxDBWriter"],
    thrift_writer: Optional["ThriftWriter"],
    mqtt_pub_writer: Optional["MQTTPublisherWriter"],
    metrics: Metrics,
    logger: logging.Logger,
    shutdown_event: asyncio.Event,
) -> None:
    """Main OPC-UA connection loop with reconnection logic."""
    reconnect_delay = server_cfg.initial_reconnect_delay

    # Apply server-id name qualification once (outside the reconnect loop).
    # The derived views (nodes_by_id, subscription_nodes, polling_groups) are
    # rebuilt inside `async with client:` on every (re)connect because
    # browse_children nodes require a live connection to be expanded.
    qualified_nodes = _qualify_nodes(server_nodes, server_cfg.server_id)

    # Placeholders — set inside the connection block before first use.
    nodes_by_id: Dict[str, NodeConfig] = {}
    subscription_nodes: Dict[str, NodeConfig] = {}
    polling_groups: Dict[int, List[NodeConfig]] = {}
    deadband_filter: Any = None
    aggregation_manager: Any = None
    polling_node_count = 0

    while not shutdown_event.is_set():
        client = None
        polling_manager = None
        metrics.connection_state = ConnectionState.CONNECTING

        try:
            logger.info(f"Connecting to {server_cfg.server_url}...")
            client = Client(server_cfg.server_url)
            client.session_timeout = server_cfg.session_timeout_ms
            client.secure_channel_timeout = server_cfg.secure_channel_timeout_ms
            client.request_timeout = server_cfg.request_timeout_ms
            client.renew_session_enabled = False
            await apply_security(client, server_cfg.security, logger)

            async with client:
                metrics.connection_state = ConnectionState.CONNECTED
                logger.info("✓ Connected to OPC-UA server")

                # Browse expansion: replace browse_children=True NodeConfig
                # entries with their discovered Variable children.
                # Fast pass-through when no node has browse_children=True.
                # Runs on every (re)connect so address space changes are picked up.
                expanded_nodes = await _expand_browse_nodes(client, qualified_nodes, logger)

                # Rebuild all derived views from the (possibly expanded) node list.
                nodes_by_id = {n.node_id: n for n in expanded_nodes}
                subscription_nodes = {
                    n.node_id: n for n in expanded_nodes
                    if n.mode == NodeMode.SUBSCRIPTION
                }
                polling_groups = {}
                for n in expanded_nodes:
                    if n.mode == NodeMode.POLLING:
                        polling_groups.setdefault(n.polling_interval_ms, []).append(n)

                deadband_filter = DeadbandFilter(expanded_nodes, logger)
                aggregation_manager = AggregationManager(
                    expanded_nodes, csv_writer, db_writer, influx_writer, thrift_writer, logger
                )

                polling_node_count = sum(len(v) for v in polling_groups.values())
                logger.info(
                    f"Node configuration: {len(subscription_nodes)} subscription, "
                    f"{polling_node_count} polling"
                )
                deadband_nodes = [n for n in expanded_nodes if n.deadband.type != DeadbandType.NONE]
                if deadband_nodes:
                    logger.info(f"Deadband filter: {len(deadband_nodes)} nodes configured")
                    for n in deadband_nodes:
                        logger.info(f"  {n.name}: {n.deadband.type.value} = {n.deadband.value}")
                agg_nodes = [n for n in expanded_nodes if n.aggregation.type != AggregationType.NONE]
                if agg_nodes:
                    logger.info(f"Aggregation: {len(agg_nodes)} nodes configured")
                    for n in agg_nodes:
                        logger.info(
                            f"  {n.name}: {n.aggregation.type.value} "
                            f"every {n.aggregation.interval_seconds}s"
                        )
                for interval, grp_nodes in polling_groups.items():
                    logger.info(f"  Polling group {interval}ms: {[n.name for n in grp_nodes]}")

                await initial_read(
                    client, nodes_by_id, csv_writer, db_writer, influx_writer,
                    thrift_writer, mqtt_pub_writer, logger
                )

                if aggregation_manager.has_aggregations:
                    await aggregation_manager.start()

                if subscription_nodes:
                    handler = SubscriptionHandler(
                        subscription_nodes,
                        csv_writer,
                        db_writer,
                        influx_writer,
                        thrift_writer,
                        mqtt_pub_writer,
                        metrics,
                        deadband_filter,
                        aggregation_manager,
                        logger,
                        server_cfg.log_values_to_console,
                    )
                    sub = await client.create_subscription(server_cfg.subscription_ms, handler)
                    logger.info(f"Subscription created ({server_cfg.subscription_ms}ms)")

                    subscribed = 0
                    # See clients/opcua/polling.py: StatusValueTimestamp trigger
                    # forces Kepware to send a notification on every scan, not
                    # only on value change. Required for steady InfluxDB write
                    # rate when use_ingest_timestamp=False.
                    ts_filter = make_timestamp_trigger_filter()
                    for nid in subscription_nodes:
                        try:
                            await sub._subscribe(client.get_node(nid), mfilter=ts_filter)
                            subscribed += 1
                        except Exception as e:
                            logger.error(f"Subscribe failed for {nid}: {e}")
                    logger.info(f"✓ {subscribed}/{len(subscription_nodes)} subscription nodes active")

                if polling_groups:
                    polling_manager = PollingManager(
                        client=client,
                        server_url=server_cfg.server_url,
                        security_config=server_cfg.security,
                        polling_groups=polling_groups,
                        csv_writer=csv_writer,
                        db_writer=db_writer,
                        influx_writer=influx_writer,
                        thrift_writer=thrift_writer,
                        mqtt_pub_writer=mqtt_pub_writer,
                        metrics=metrics,
                        deadband_filter=deadband_filter,
                        aggregation_manager=aggregation_manager,
                        logger=logger,
                        log_values=server_cfg.log_values_to_console,
                        read_timeout_sec=server_cfg.polling_read_timeout_sec,
                        stats_interval_sec=server_cfg.polling_stats_interval_sec,
                        startup_delay_sec=server_cfg.polling_startup_delay_sec,
                        session_timeout_ms=60000,
                    )
                    await polling_manager.start()
                    logger.info(
                        f"✓ Polling active for {polling_node_count} nodes (subscription-cached)"
                    )

                reconnect_delay = server_cfg.initial_reconnect_delay

                # Keepalive loop
                server_state = client.get_node("i=2259")
                while not shutdown_event.is_set():
                    try:
                        await asyncio.wait_for(server_state.read_value(), timeout=5.0)
                        logger.debug("Keepalive OK")
                    except asyncio.TimeoutError:
                        logger.warning("Keepalive timeout")
                    except Exception as e:
                        logger.warning(f"Keepalive error: {e}")
                        break
                    try:
                        await asyncio.wait_for(
                            shutdown_event.wait(),
                            timeout=server_cfg.keepalive_interval_sec,
                        )
                        break
                    except asyncio.TimeoutError:
                        pass

        except asyncio.CancelledError:
            logger.info("Connection loop cancelled")
            raise

        except Exception as e:
            metrics.connection_lost_count += 1
            metrics.reconnect_count += 1
            metrics.connection_state = ConnectionState.RECONNECTING
            metrics.record_error()
            logger.error(f"Connection lost: {type(e).__name__}: {e}")

            if not shutdown_event.is_set():
                logger.info(f"Reconnecting in {reconnect_delay:.0f}s...")
                try:
                    await asyncio.wait_for(shutdown_event.wait(), timeout=reconnect_delay)
                except asyncio.TimeoutError:
                    pass
                reconnect_delay = min(
                    reconnect_delay * server_cfg.reconnect_backoff_multiplier,
                    server_cfg.max_reconnect_delay,
                )

        finally:
            if aggregation_manager is not None and aggregation_manager.has_aggregations:
                await aggregation_manager.stop()
            if polling_manager:
                await polling_manager.stop()
            if client:
                with suppress(Exception):
                    await client.disconnect()

    metrics.connection_state = ConnectionState.SHUTTING_DOWN
    logger.info("Connection loop stopped")

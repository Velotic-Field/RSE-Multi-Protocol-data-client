"""
writers/thrift.py
Async-friendly Thrift writer for Axeda / ThingWorx Agent.

Tag naming convention:
    poll.<node-name>   – data from OPC-UA polling nodes
    sub.<node-name>    – data from OPC-UA subscription nodes
    agg.<node-name>    – aggregated data (avg, min, max, …)
    s7:<node-name>     – Siemens S7 data (prefix set by caller)
    mb:<node-name>     – Modbus data    (prefix set by caller)

Synchronous Thrift calls are dispatched to an executor thread so
they never block the asyncio event loop.

Connection lifecycle
--------------------
connect()                  Called at startup and by reconnect_loop_task.
reconnect_loop_task()      Runs continuously; retries with exponential
                           back-off when disconnected.
                           In unix mode: waits for _agent_ready_event
                           (set by notification_server_task on
                           OnSystemRegistered) before connecting.
connection_watchdog_task() Periodic health ping; marks disconnected on
                           failure so the reconnect loop picks it up.
auto_flush_task()          Drains the queue every flush_interval_sec.
notification_server_task() Unix mode only.  Binds notify_socket_path
                           (default /tmp/ThriftNotification), accepts the
                           agent's xgThriftNotifier connection, drains the
                           three startup notifications (OnAgentStarted →
                           OnInternetConnect → OnSystemRegistered) and sets
                           _agent_ready_event so the reconnect loop knows
                           the agent is up and /tmp/ThriftServer is ready.
                           Keeps the connection open (agent closes it on
                           shutdown).  Restarts automatically on disconnect.

Transport modes
---------------
  unix  – POSIX Unix Domain Socket.  Set transport="unix" and
          unix_socket_path="/tmp/ThriftServer".
          Works on Linux (including aarch64), macOS.  Not supported on Windows.
          No TLS (socket is local-only by definition), no TCP keepalive.
          Best choice when the Axeda agent runs on the same machine.

  pipe  – Windows named pipe.  Set transport="pipe" and named_pipe=<name>.
          Windows only.  No TLS, no TCP keepalive.

  tls   – TCP with TLS encryption.  Set host, port, and optionally ca_cert /
          client_cert / client_key for mTLS.  Use for remote agents or when
          the agent is on a different machine.

  tcp   – Plain TCP, no encryption.  Local/trusted networks only.

SSL_ERROR_SYSCALL / "unexpected exception" explained
----------------------------------------------------
When the Axeda agent closes a TLS session silently (idle timeout, session
lifetime limit, or server restart) the client only discovers the dead socket
on the next flush write attempt.  The exact failure chain is:

  1. ssl.SSLError(SSL_ERROR_SYSCALL=5, ECONNRESET/WSAECONNRESET) is raised
     inside Thrift's TSocket.read() / write()
  2. Thrift catches it and re-raises as:
       TTransportException(type=UNKNOWN, message="unexpected exception")
     discarding the original ssl.SSLError entirely – no .inner attribute.
  3. flush() catches TTransportException and calls _close_transport().
  4. _close_transport() calls socket.close() on the already-dead socket;
     the OS sends TCP RST → the Axeda server logs:
       "SSL_read: An existing connection was forcibly closed by the remote
        host. (SSL_error_code = 5)"
     This is the CONSEQUENCE of our close(), not the original cause.

Three fixes applied
-------------------
  1. _format_transport_exc() – walks exc.inner / __cause__ / __context__
     so the log message shows the real SSL error, not just "unexpected exception".
     Used in flush() and connect() error handlers.

  2. TCP keepalive – _apply_tcp_keepalive() is called after transport.open().
     The OS sends periodic ACK probes (every 60 s idle, 10 s between probes,
     drop after 3 misses).  This keeps NAT state alive and lets the OS detect
     a dead server connection *before* the next flush rather than mid-RPC.

  3. Graceful SSL shutdown – _close_transport() calls ssl.SSLSocket.unwrap()
     before socket.close().  This sends the SSL close_notify alert so the server
     receives a clean EOF instead of TCP RST, eliminating the server-side
     "forcibly closed" log noise.

Tag-level error handling
------------------------
When the Thrift server rejects a tag the writer isolates the offending
tag by retrying the batch one item at a time.  Any tag that raises a
tag-level ThriftServiceException is added to an internal blacklist
(_bad_tags) and silently skipped from that point on.

Threading model
---------------
auto_flush_task, connection_watchdog_task, and the reconnect loop all
dispatch blocking Thrift calls to the default ThreadPoolExecutor via
run_in_executor().  A single threading.Lock (_thrift_lock) serialises all
synchronous Thrift socket operations so two executor threads can never
interleave bytes on the same TLS socket simultaneously.
"""

from __future__ import annotations

import asyncio
import errno as _errno
import logging
import os
import threading
import time
from collections import deque
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set, Tuple

from config.models import ThriftConfig
from core.metrics import Metrics
from core.utils import TIMESTAMP_FORMAT

# ---------------------------------------------------------------------------
# Optional Thrift imports – split into two stages for clear error messages
# ---------------------------------------------------------------------------
import ssl as _ssl
import socket as _socket

_THRIFT_AVAILABLE = False
_THRIFT_MISSING_REASON: str = ""

# Stage 1 – thrift runtime (pip install thrift)
try:
    from thrift.transport import TSocket as _TSocket, TTransport as _TTransport
    from thrift.transport.TTransport import (
        TTransportException as _TTransportException,
        TBufferedTransport as _TBufferedTransport,
    )
    from thrift.protocol import TBinaryProtocol as _TBinaryProtocol
    from thrift.Thrift import TException as _TException
    try:
        from thrift.transport import TPipe as _TPipeModule
        _PIPE_SUPPORTED = True
    except ImportError:
        _PIPE_SUPPORTED = False
    _THRIFT_PKG_OK = True
except ImportError as _e:
    _THRIFT_PKG_OK = False
    _PIPE_SUPPORTED = False
    _THRIFT_MISSING_REASON = (
        f"thrift package not installed ({_e}). "
        "Fix with:  pip install thrift"
    )

# Stage 2 – axeda stubs (AgentThriftServices.py / AxedaDataSrcAndCtrl_types.py)
if _THRIFT_PKG_OK:
    try:
        from axeda.AxedaDataSrcAndCtrl_types import (
            TDataItem, TDataValue, TDateTime, TDeviceIdentification,
            TDataType, TDataQuality, ThriftServiceException,
        )
        from axeda.AgentThriftServices import Client as _AgentClient
        _THRIFT_AVAILABLE = True
    except ImportError as _e:
        _THRIFT_MISSING_REASON = (
            f"Axeda stubs not found or broken ({_e}). "
            "Ensure AgentThriftServices.py and AxedaDataSrcAndCtrl_types.py "
            "are present in the axeda/ package folder alongside an __init__.py."
        )


class ThriftWriter:
    """Async-friendly Thrift writer – see module docstring for full details."""

    # ThriftServiceException error codes that are tag-level (not connection-level)
    _TAG_LEVEL_ERRORS: Set[int] = {
        1,   # Failed              – generic operation failed
        4,   # Range               – value outside configured min/max
        5,   # ReadOnly            – tag is read-only in Agent model
        6,   # UnknownItemName     – tag not defined in Agent
        8,   # BadQuality
        9,   # MismatchedDataType  – e.g. Analog → Digital tag
        10,  # NotFound
        11,  # InvalidParameter
        12,  # NotImplemented
    }

    _MODE_PREFIX = {
        "polling":      "poll.",
        "subscription": "sub.",
        "aggregation":  "agg.",
    }

    def __init__(self, config: ThriftConfig, metrics: Metrics, logger: logging.Logger):
        if not _THRIFT_AVAILABLE:
            raise ImportError(
                f"Thrift unavailable: {_THRIFT_MISSING_REASON}"
            )
        self.config = config
        self.metrics = metrics
        self.logger = logger.getChild("thrift")

        self._queue: deque = deque(maxlen=config.max_queue_size)
        self._lock = asyncio.Lock()
        self._transport = None
        self._client: Optional[_AgentClient] = None
        self._gateway: Optional[TDeviceIdentification] = None
        self._connected = False
        self._connect_lock = asyncio.Lock()
        # Threading lock that serialises ALL synchronous Thrift socket calls.
        # auto_flush_task and connection_watchdog_task both dispatch to the
        # default ThreadPoolExecutor, so without this lock they can run
        # concurrently in two OS threads and interleave bytes on the same SSL
        # socket – corrupting the TLS state and causing the remote peer to
        # receive a TCP RST instead of a clean SSL_shutdown.
        self._thrift_lock = threading.Lock()
        self._bad_tags: Set[str] = set()
        self._total_writes = 0
        self._total_errors = 0
        self._total_skipped = 0
        self._stopping = False
        # Unix mode: set by notification_server_task when OnSystemRegistered
        # is received – gates the reconnect loop so we never try to connect
        # to /tmp/ThriftServer before the agent has finished booting.
        self._agent_ready_event = asyncio.Event()
        self._last_notifications: List[str] = []
        self._last_ping_ok: Optional[datetime] = None
        self._reconnect_event = asyncio.Event()   # set when disconnected → wake reconnect loop
        self._shutdown_event = asyncio.Event()    # set by close() – wakes any sleeping wait_for

    # ------------------------------------------------------------------
    # Synchronous helpers (called from executor thread)
    # ------------------------------------------------------------------

    # ------------------------------------------------------------------
    # Exception formatting helper
    # ------------------------------------------------------------------

    @staticmethod
    def _format_transport_exc(exc: Exception) -> str:
        """
        Return a human-readable string that exposes the REAL cause of a
        Thrift TTransportException.

        Thrift catches any unrecognised exception in TSocket.read()/write()
        and re-raises it as:
            TTransportException(type=UNKNOWN, message="unexpected exception", inner=<real>)

        str(exc) only shows "unexpected exception", hiding the root cause.
        This helper walks the exception chain so the log shows something like:
            unexpected exception  →  SSLError(SSL_ERROR_SYSCALL, 'ECONNRESET')
            unexpected exception  →  timeout('timed out')
        """
        parts = [str(exc)]
        # Thrift ≥ 0.13 stores the original exception as .inner
        inner = getattr(exc, "inner", None)
        if inner and str(inner) not in parts:
            parts.append(f"{type(inner).__name__}({inner})")
        # Python exception chaining (__cause__ / __context__)
        for attr in ("__cause__", "__context__"):
            chained = getattr(exc, attr, None)
            if chained and chained is not inner:
                label = str(chained)
                if label not in parts:
                    parts.append(f"{type(chained).__name__}({label})")
                    break   # one level is enough
        return "  →  ".join(parts)

    @staticmethod
    def _apply_tcp_keepalive(handle, logger) -> None:
        """
        Enable TCP keepalive on an open socket handle.

        Why this matters
        ----------------
        SSL_error_code=5 (SSL_ERROR_SYSCALL / ECONNRESET / WSAECONNRESET) during
        flush is almost always caused by one of two silent connection killers:

          • Server-side idle timeout – the Axeda agent closes connections that
            have sent no data in > N seconds.  The client only discovers this
            on the NEXT write attempt, which returns ECONNRESET.

          • Firewall / NAT idle session expiry – a stateful firewall silently
            drops TCP sessions idle for 30–120 s.  The OS receives RST on the
            next packet and raises ECONNRESET.

        TCP keepalive fixes both: the OS sends periodic ACK probes on idle
        connections, keeping NAT tables alive and letting us detect a dead server
        quickly (before the next flush) rather than mid-RPC.

        Parameters used
        ---------------
          SO_KEEPALIVE = 1       enable keepalive on this socket
          TCP_KEEPIDLE = 60 s    first probe after 60 s idle  (Linux / macOS)
          TCP_KEEPINTVL = 10 s   subsequent probes every 10 s (Linux / macOS)
          TCP_KEEPCNT = 3        drop after 3 missed probes   (Linux / macOS)

        On Windows only SO_KEEPALIVE is set (fine-grained timing uses a separate
        WSAIoctl call not exposed here; the watchdog_task compensates).

        Keepalive is best-effort – failures are logged at DEBUG and ignored.
        """
        try:
            handle.setsockopt(_socket.SOL_SOCKET, _socket.SO_KEEPALIVE, 1)
            if hasattr(_socket, "TCP_KEEPIDLE"):    # Linux / macOS
                handle.setsockopt(_socket.IPPROTO_TCP, _socket.TCP_KEEPIDLE,  60)
                handle.setsockopt(_socket.IPPROTO_TCP, _socket.TCP_KEEPINTVL, 10)
                handle.setsockopt(_socket.IPPROTO_TCP, _socket.TCP_KEEPCNT,    3)
                logger.debug(
                    "[Thrift] TCP keepalive enabled (idle=60s, interval=10s, count=3)"
                )
            else:
                logger.debug("[Thrift] TCP keepalive enabled (SO_KEEPALIVE only)")
        except Exception as ka_exc:
            logger.debug(f"[Thrift] TCP keepalive not available on this platform: {ka_exc}")

    def _build_transport(self):
        """
        Build and open the Thrift transport (synchronous, runs in executor).

        Transport selection:
          unix  – POSIX Unix Domain Socket (local agent on Linux / macOS / aarch64)
          pipe  – Windows named pipe (local Axeda agent, fastest on Windows)
          tls   – TCP with TLS (remote or secured local agent)
          tcp   – Plain TCP (local/trusted network only)

        NOTE: Axeda agent requires TBufferedTransport (unframed).
        TFramedTransport prepends a 4-byte length prefix the agent does not
        expect – the agent hangs waiting for a valid frame and GetDeviceIds()
        times out. Do NOT change this to TFramedTransport.
        """
        cfg = self.config
        transport_type = cfg.transport.lower()
        use_tls = cfg.tls_enabled or transport_type == "tls"
        timeout_ms = int(cfg.timeout_seconds * 1000)
        is_unix = transport_type == "unix"

        if is_unix:
            import sys as _sys
            if _sys.platform == "win32":
                raise RuntimeError(
                    "Unix Domain Socket transport (transport='unix') is not supported "
                    "on Windows. Use transport='pipe' for a local Windows agent, or "
                    "transport='tcp' / 'tls' for a remote agent."
                )
            path = cfg.unix_socket_path.strip().rstrip("/")   # strip whitespace + trailing slash
            if not path:
                raise RuntimeError(
                    "transport='unix' requires unix_socket_path to be set in config.json. "
                    "Set it to the ThriftServer socket (NOT ThriftNotification). "
                    "Example: \"unix_socket_path\": \"/tmp/ThriftServer\""
                )
            if len(path) > 100:
                self.logger.warning(
                    f"[Thrift] unix_socket_path is {len(path)} chars; "
                    "Linux limit is 108, macOS limit is 104 – consider a shorter path."
                )
            import os as _os
            if _os.path.isdir(path):
                raise RuntimeError(
                    f"unix_socket_path '{path}' is a directory, not a socket file. "
                    "The Axeda agent creates a socket FILE named ThriftServer (the data-write "
                    "channel). ThriftNotification is a separate socket for agent callbacks "
                    "and is not needed here. "
                    f"Run: find {_os.path.dirname(path) or '/tmp'} -maxdepth 1 -type s "
                    "to list socket files in that directory."
                )
            if not hasattr(_socket, "AF_UNIX"):
                raise RuntimeError("AF_UNIX is not available on this Python build.")
            self.logger.debug(f"[Thrift] Connecting via Unix Domain Socket: {path}")

            # Use a raw AF_UNIX socket injected into a plain TSocket.
            # TUnixSocket / TSocket(unix_socket=) are not present in all thrift
            # builds (the attribute name varies by version and fork).  The raw
            # socket approach works with every thrift version: TBufferedTransport
            # only needs the underlying object to have an open .handle – it does
            # not care how the socket was created.
            raw_sock = _socket.socket(_socket.AF_UNIX, _socket.SOCK_STREAM)
            raw_sock.settimeout(cfg.timeout_seconds)
            raw_sock.connect(path)
            raw_transport = _TSocket.TSocket()
            raw_transport.handle = raw_sock

        elif transport_type == "pipe":
            if not _PIPE_SUPPORTED:
                raise RuntimeError(
                    "Named-pipe transport is not available in this Thrift build. "
                    "Use transport='tcp' or 'tls' instead."
                )
            pipe_name = cfg.named_pipe
            if not pipe_name.lower().startswith(r"\\.\pipe"):
                pipe_name = r"\\.\pipe" + "\\" + pipe_name.lstrip("\\/")
            self.logger.debug(f"[Thrift] Opening named pipe: {pipe_name}")
            raw_transport = _TPipeModule.TPipe(pipe_name)

        elif use_tls:
            self.logger.debug(
                f"[Thrift] Connecting TLS to {cfg.host}:{cfg.port} "
                f"(ca_cert={'set' if cfg.ca_cert else 'none'}, "
                f"client_cert={'set' if cfg.client_cert else 'none'})"
            )
            ctx = _ssl.SSLContext(_ssl.PROTOCOL_TLS_CLIENT)
            # Enforce TLS 1.2 minimum – the Axeda agent rejects TLS 1.0/1.1
            # with "tlsv1 alert protocol version". PROTOCOL_TLS_CLIENT alone
            # does not guarantee this across all Python / OpenSSL builds.
            ctx.minimum_version = _ssl.TLSVersion.TLSv1_2
            ctx.check_hostname = False
            if cfg.ca_cert and os.path.isfile(cfg.ca_cert):
                ctx.verify_mode = _ssl.CERT_REQUIRED
                ctx.load_verify_locations(cfg.ca_cert)
                self.logger.debug(f"[Thrift] TLS: verifying server cert against {cfg.ca_cert}")
            else:
                ctx.verify_mode = _ssl.CERT_NONE
                self.logger.debug("[Thrift] TLS: server certificate NOT verified (no ca_cert set)")
            if cfg.client_cert and cfg.client_key:
                if not os.path.isfile(cfg.client_cert):
                    raise FileNotFoundError(f"client_cert not found: {cfg.client_cert}")
                if not os.path.isfile(cfg.client_key):
                    raise FileNotFoundError(f"client_key not found: {cfg.client_key}")
                ctx.load_cert_chain(certfile=cfg.client_cert, keyfile=cfg.client_key)
                self.logger.debug("[Thrift] TLS: mTLS client certificate loaded")

            class _TLSSocket(_TSocket.TSocket):
                def open(self):
                    super().open()
                    self.handle = ctx.wrap_socket(
                        self.handle, server_hostname=cfg.host
                    )

            sock = _TLSSocket(cfg.host, cfg.port)
            sock.setTimeout(timeout_ms)
            raw_transport = sock

        else:
            self.logger.debug(f"[Thrift] Connecting TCP (plain) to {cfg.host}:{cfg.port}")
            sock = _TSocket.TSocket(cfg.host, cfg.port)
            sock.setTimeout(timeout_ms)
            raw_transport = sock

        # Axeda agent requires TBufferedTransport (unframed – do NOT use TFramedTransport)
        transport = _TBufferedTransport(raw_transport)
        protocol  = _TBinaryProtocol.TBinaryProtocol(transport)
        # For Unix domain sockets the raw socket is already connected above;
        # calling transport.open() would invoke TSocket.open() which raises
        # TTransportException(ALREADY_OPEN) when .handle is already set.
        # For all other transports open() performs the actual TCP connect.
        if not is_unix:
            transport.open()

        # Enable TCP keepalive so the OS probes idle connections every ~60 s.
        # Without this, a server-side idle-timeout or NAT expiry kills the TLS
        # session silently; the client only discovers it on the next flush write
        # (ECONNRESET / SSL_ERROR_SYSCALL – "unexpected exception").
        # Keepalive lets the OS detect the dead connection *before* the next
        # flush and gives the watchdog a chance to reconnect cleanly.
        # Skip for Unix Domain Sockets (no IP layer) and named pipes.
        if not is_unix and transport_type != "pipe":
            sock_handle = getattr(raw_transport, "handle", None)
            if sock_handle:
                self._apply_tcp_keepalive(sock_handle, self.logger)

        client = _AgentClient(protocol)

        if cfg.username:
            self.logger.debug(f"[Thrift] Logging in as '{cfg.username}'")
            try:
                client.Login(cfg.username, cfg.password)
            except Exception as exc:
                transport.close()
                raise RuntimeError(
                    f"Thrift Login() failed for user '{cfg.username}': {exc}"
                ) from exc

        # Resolve gateway in the same executor call so the full handshake
        # (connect → Login → GetDeviceIds) is one atomic blocking operation
        # with no asyncio scheduling gap between RPCs.
        gateway = self._resolve_gateway(client, transport)
        return transport, client, gateway

    def _close_transport(self):
        """Close current transport (synchronous, thread-safe)."""
        with self._thrift_lock:
            if self._transport:
                # Attempt graceful SSL shutdown before closing the socket.
                # Only relevant for tls transport – Unix Domain Sockets and
                # named pipes have no SSL layer.
                # Without ssl.unwrap() the OS sends TCP RST on close(), which
                # causes the Axeda server to log:
                #   "SSL_read: An existing connection was forcibly closed by
                #    the remote host. (SSL_error_code = 5)"
                # Sending SSL close_notify first gives the server a clean EOF.
                # This is best-effort – if the transport is already dead the
                # unwrap() will simply raise and we close anyway.
                if self.config.transport.lower() in ("tls",) or self.config.tls_enabled:
                    try:
                        raw = (
                            getattr(self._transport, "_trans", None)
                            or getattr(self._transport, "trans", None)
                        )
                        sock = getattr(raw, "handle", None)
                        if sock and hasattr(sock, "unwrap"):
                            sock.unwrap()
                    except Exception:
                        pass
                try:
                    self._transport.close()
                except Exception:
                    pass
            self._transport = None
            self._client = None
            self._gateway = None
            self._connected = False

    def _resolve_gateway(
        self, client, transport
    ) -> "TDeviceIdentification":
        """
        Resolve gateway device identity (synchronous, called inside executor).
        Closes transport on failure so no half-open connection is left behind.
        """
        if self.config.device_model and self.config.device_serial:
            return TDeviceIdentification(
                model=self.config.device_model,
                serial=self.config.device_serial,
            )
        try:
            device_ids = client.GetDeviceIds()
        except Exception as exc:
            transport.close()
            raise RuntimeError(
                f"GetDeviceIds() failed: {exc}. "
                "Check the Axeda agent is running, reachable, and the transport "
                "matches the agent configuration (tcp / tls / pipe)."
            ) from exc
        if not device_ids:
            transport.close()
            raise RuntimeError(
                "GetDeviceIds() returned an empty list. "
                "Ensure the Axeda agent is running and has at least one "
                "device registered in its configuration."
            )
        return device_ids[0]

    @staticmethod
    def _parse_plc_ts_ms(plc_timestamp: str) -> int:
        """
        Parse PLC timestamp ('YYYY-MM-DD HH:MM:SS.fff') to epoch ms (UTC).
        Falls back to local now on parse failure so a malformed timestamp
        never blocks data delivery.
        """
        try:
            ts = datetime.strptime(plc_timestamp, TIMESTAMP_FORMAT)
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            return int(ts.timestamp() * 1000)
        except Exception:
            return int(time.time() * 1000)

    @staticmethod
    def _map_quality(quality: str) -> int:
        """Map OPC-UA status name to TDataQuality (Good / Uncertain / Bad)."""
        if not quality:
            return TDataQuality.Good
        if quality.startswith("Good"):
            return TDataQuality.Good
        if quality.startswith("Uncertain"):
            return TDataQuality.Uncertain
        if quality.startswith("Bad"):
            return TDataQuality.Bad
        return TDataQuality.Good

    def _make_data_item(
        self, tag_name: str, value, plc_timestamp: str, quality: str
    ) -> "TDataItem":
        """
        Create a TDataItem from a Python value.

        Type mapping:
          bool    → Digital  (checked before int – bool is subclass of int)
          numeric → Analog
          other   → String

        Timestamp: parsed from plc_timestamp (PLC SourceTimestamp). Falls
        back to local clock only when parsing fails — so a flush of items
        queued seconds ago still carries the original PLC timestamp.
        """
        ts_ms = self._parse_plc_ts_ms(plc_timestamp)
        q = self._map_quality(quality)

        if isinstance(value, bool):
            di = TDataItem(name=tag_name, data_type=TDataType.Digital, quality=q)
            di.timeStamp.milliseconds = ts_ms
            di.value.digitalValue = bool(value)
            return di

        try:
            fval = float(value)
            di = TDataItem(name=tag_name, data_type=TDataType.Analog, quality=q)
            di.timeStamp.milliseconds = ts_ms
            di.value.analogValue = float(int(fval)) if fval == int(fval) else fval
            return di
        except (TypeError, ValueError):
            pass

        di = TDataItem(name=tag_name, data_type=TDataType.String, quality=q)
        di.timeStamp.milliseconds = ts_ms
        di.value.stringValue = str(value) if value is not None else ""
        return di

    def _is_tag_level_error(self, exc: Exception) -> bool:
        try:
            if isinstance(exc, ThriftServiceException):
                return exc.errorCode in self._TAG_LEVEL_ERRORS
        except Exception:
            pass
        return False

    def _send_one_sync(self, tag: str, value, plc_ts: str, quality: str) -> None:
        item = self._make_data_item(tag, value, plc_ts, quality)
        self._client.SetDataItemDirect(self._gateway, item)

    def _send_batch_sync(self, batch: list) -> Tuple[int, int]:
        """
        Send a batch of (tag, value, plc_timestamp, quality) tuples
        (synchronous, runs in executor). Returns (sent_count, skipped_count).
        Holds _thrift_lock for the entire duration so the watchdog ping and
        a concurrent flush can never share the SSL socket simultaneously.
        """
        with self._thrift_lock:
            return self._send_batch_locked(batch)

    def _send_batch_locked(self, batch: list) -> Tuple[int, int]:
        """Inner send logic – must be called with _thrift_lock held."""
        if not self._connected or self._client is None:
            raise ConnectionError("Thrift not connected")

        good = [item for item in batch if item[0] not in self._bad_tags]
        skipped = len(batch) - len(good)
        if not good:
            return 0, skipped

        if len(good) == 1:
            tag, value, plc_ts, quality = good[0]
            try:
                self._send_one_sync(tag, value, plc_ts, quality)
                return 1, skipped
            except Exception as exc:
                if self._is_tag_level_error(exc):
                    self._blacklist_tag(tag, exc)
                    return 0, skipped + 1
                raise

        items = [self._make_data_item(tag, val, plc_ts, q) for tag, val, plc_ts, q in good]
        try:
            self._client.SetDataItemsDirect(self._gateway, items)
            return len(good), skipped
        except Exception as bulk_exc:
            if not self._is_tag_level_error(bulk_exc):
                raise
            self.logger.debug(
                f"Bulk send raised tag-level error ({bulk_exc}), isolating with per-item retry..."
            )
            sent = 0
            for tag, value, plc_ts, quality in good:
                if tag in self._bad_tags:
                    skipped += 1
                    continue
                try:
                    self._send_one_sync(tag, value, plc_ts, quality)
                    sent += 1
                except Exception as item_exc:
                    if self._is_tag_level_error(item_exc):
                        self._blacklist_tag(tag, item_exc)
                        skipped += 1
                    else:
                        raise
            return sent, skipped

    def _blacklist_tag(self, tag: str, exc: Exception) -> None:
        self._bad_tags.add(tag)
        try:
            code = exc.errorCode
            from axeda.AxedaDataSrcAndCtrl_types import TExceptionErrorCodes
            code_name = TExceptionErrorCodes._VALUES_TO_NAMES.get(code, str(code))
            msg = getattr(exc, "errorMessage", "") or ""
            detail = f"errorCode={code_name}" + (f", serverMessage={msg!r}" if msg else "")
        except Exception:
            detail = str(exc)
        self.logger.warning(
            f"Thrift tag '{tag}' permanently skipped – {detail}. "
            "Check the data item is defined and writable in the Axeda Agent configuration."
        )
        self._total_skipped += 1

    def _ping_sync(self) -> bool:
        """Health-check ping – holds _thrift_lock so it never races with a flush."""
        with self._thrift_lock:
            try:
                if self._client is None:
                    return False
                self._client.GetMessageQueueLevelPct()
                return True
            except Exception:
                return False

    # ------------------------------------------------------------------
    # Async public API
    # ------------------------------------------------------------------

    async def connect(self) -> bool:
        """
        Establish the Thrift connection (idempotent, thread-safe).
        Returns True on success, False on failure.
        Logs the specific failure reason so it is actionable.
        """
        async with self._connect_lock:
            if self._connected:
                return True
            if self._stopping:
                return False
            try:
                loop = asyncio.get_running_loop()
                transport, client, gateway = await loop.run_in_executor(None, self._build_transport)
                self._transport = transport
                self._client = client
                self._gateway = gateway
                self._connected = True
                self._reconnect_event.clear()
                self.logger.info(
                    f"[Thrift] Connected ✓  {self.config.host}:{self.config.port} | "
                    f"transport={self.config.transport} | "
                    f"gateway={gateway.model}/{gateway.serial}"
                )
                if self._bad_tags:
                    self.logger.info(
                        f"[Thrift] {len(self._bad_tags)} tag(s) remain blacklisted "
                        f"from previous session: {sorted(self._bad_tags)}"
                    )
                return True

            except FileNotFoundError as exc:
                # Two very different causes share FileNotFoundError:
                #   a) transport='unix': raw_sock.connect(path) raises ENOENT when
                #      the socket file does not exist yet (agent not started).
                #   b) transport='tls': os.path.isfile(client_cert) guard raises
                #      FileNotFoundError for a missing certificate file.
                # Distinguish them by checking the transport type.
                if self.config.transport.lower() == "unix":
                    path = self.config.unix_socket_path.strip().rstrip("/")
                    self.logger.warning(
                        f"[Thrift] Unix socket not found: '{path}' does not exist. "
                        "Is the Axeda agent running? "
                        f"Run: find /tmp -maxdepth 1 -type s  to locate the socket file."
                    )
                else:
                    self.logger.error(f"[Thrift] Certificate file missing: {exc}")
            except ConnectionRefusedError as exc:
                # Unix socket exists but no process is listening on it.
                if self.config.transport.lower() == "unix":
                    path = self.config.unix_socket_path.strip().rstrip("/")
                    self.logger.warning(
                        f"[Thrift] Unix socket exists but agent is not listening: '{path}'. "
                        "The Axeda agent may still be starting up."
                    )
                else:
                    self.logger.warning(f"[Thrift] Connection refused: {exc}")
            except RuntimeError as exc:
                self.logger.error(f"[Thrift] Setup error: {exc}")
            except _TTransportException as exc:
                # Distinguish common transport failures
                msg = str(exc)
                if self.config.transport.lower() == "unix":
                    self.logger.warning(
                        f"[Thrift] Unix socket transport error – "
                        f"check '{self.config.unix_socket_path}' is a valid socket: {exc}"
                    )
                elif "Connection refused" in msg or "111" in msg:
                    self.logger.warning(
                        f"[Thrift] Connection refused – is the Axeda agent running on "
                        f"{self.config.host}:{self.config.port}? ({exc})"
                    )
                elif "timed out" in msg.lower() or "110" in msg:
                    self.logger.warning(
                        f"[Thrift] Connection timed out ({self.config.timeout_seconds}s) – "
                        f"check host/port and firewall ({exc})"
                    )
                else:
                    self.logger.warning(f"[Thrift] Transport error: {exc}")
            except _ssl.SSLError as exc:
                reason = exc.reason or str(exc)
                if "WRONG_VERSION_NUMBER" in reason or "PROTOCOL_VERSION" in reason:
                    hint = (
                        "TLS version mismatch – server rejected the negotiated version. "
                        "Ensure the Axeda agent TLS config accepts TLS 1.2."
                    )
                elif "CERTIFICATE_VERIFY_FAILED" in reason:
                    hint = (
                        "Server certificate verification failed. "
                        "Set ca_cert to the agent's CA certificate, or clear it to skip verification."
                    )
                elif "SSLV3_ALERT_HANDSHAKE_FAILURE" in reason or "HANDSHAKE_FAILURE" in reason:
                    hint = (
                        "TLS handshake rejected by server. "
                        "Check that client_cert / client_key are correct if the agent requires mTLS."
                    )
                else:
                    hint = "Check ca_cert, client_cert, client_key in config.json"
                self.logger.error(f"[Thrift] TLS error ({reason}): {hint}")
            except OSError as exc:
                self.logger.warning(f"[Thrift] OS error connecting: {exc}")
            except Exception as exc:
                self.logger.error(
                    f"[Thrift] Unexpected connection error "
                    f"({type(exc).__name__}): {exc}"
                )

            self._close_transport()
            self._reconnect_event.set()   # wake reconnect loop
            return False

    async def close(self) -> None:
        """Signal shutdown and close the Thrift connection."""
        self._stopping = True
        self._shutdown_event.set()
        self._reconnect_event.set()
        self._agent_ready_event.set()   # unblock any waiting coroutine
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, self._close_transport)
        self.logger.info("[Thrift] Connection closed")

    # ------------------------------------------------------------------
    # Data enqueue API
    # ------------------------------------------------------------------

    async def add(
        self,
        name: str,
        value,
        plc_timestamp: str,
        quality: str,
        mode: str = "subscription",
    ) -> bool:
        """
        Enqueue a data point using the OPC-UA mode-prefix convention.
        The tag sent to Axeda will be:  poll.<name> / sub.<name> / agg.<name>
        Carries plc_timestamp + quality so flush() stamps each item with the
        PLC SourceTimestamp (not the local clock at flush time).
        """
        prefix = self._MODE_PREFIX.get(mode, "sub.")
        tag = f"{prefix}{name}"
        if tag in self._bad_tags:
            return False
        async with self._lock:
            self._queue.append((tag, value, plc_timestamp, quality))
        return True

    async def write(
        self,
        tag_key: str,
        name: str,
        value,
        plc_timestamp: str,
        quality: str = "Good",
    ) -> bool:
        """
        Enqueue a data point from Siemens / Modbus / MQTT clients.
        tag_key already contains the protocol prefix (e.g. 's7:Tank_Level',
        'mb:Motor_Speed') and is sent to Axeda as-is.
        """
        if tag_key in self._bad_tags:
            return False
        async with self._lock:
            self._queue.append((tag_key, value, plc_timestamp, quality))
        return True

    # ------------------------------------------------------------------
    # Background tasks
    # ------------------------------------------------------------------

    async def notification_server_task(self) -> None:
        """
        Unix mode only – notification server for xgThriftNotifier.

        Architecture
        ------------
        The Axeda agent's xgThriftNotifier plugin is a Thrift CLIENT that
        connects to US.  We are the SERVER on /tmp/ThriftNotification.
        The agent sends three startup notifications in order:
            OnAgentStarted → OnInternetConnect → OnSystemRegistered
        We reply void to each (blocking call from agent's perspective).
        On OnSystemRegistered we set _agent_ready_event which unblocks
        reconnect_loop_task to connect to /tmp/ThriftServer.

        The notification connection stays open after the handshake – the
        agent also uses it for OnThingWorxDataItemWrite, OnRemoteSession etc.
        We keep reading (discarding) any further notifications so the agent
        never blocks waiting for a reply.

        On disconnect we clear _agent_ready_event and loop back to accept
        the next connection (agent reconnects on restart).
        """
        if self.config.transport.lower() != "unix":
            return  # only relevant in unix mode

        notify_path = getattr(self.config, "notify_socket_path", "/tmp/ThriftNotification")

        while not self._stopping:
            # Remove stale socket file so bind() succeeds even after a crash
            try:
                os.unlink(notify_path)
            except FileNotFoundError:
                pass
            except OSError as e:
                self.logger.warning(f"[Thrift/Notify] Could not unlink {notify_path}: {e}")

            srv = None
            conn = None
            try:
                srv = _socket.socket(_socket.AF_UNIX, _socket.SOCK_STREAM)
                srv.setsockopt(_socket.SOL_SOCKET, _socket.SO_REUSEADDR, 1)
                srv.bind(notify_path)
                srv.listen(1)
                srv.setblocking(False)
                self.logger.info(f"[Thrift/Notify] Listening on {notify_path}")

                # Non-blocking accept via asyncio
                loop = asyncio.get_running_loop()
                conn, _ = await loop.sock_accept(srv)
                self.logger.info("[Thrift/Notify] Agent connected")

                # Drain handshake notifications (5 s should be plenty — the
                # agent sends OnAgentStarted / OnInternetConnect /
                # OnSystemRegistered back-to-back during boot).
                received, _alive = await loop.run_in_executor(
                    None, self._drain_notifications_sync, conn, 5.0
                )
                self._last_notifications = received

                if "OnSystemRegistered" in received:
                    self.logger.info(
                        f"[Thrift/Notify] Handshake complete: {received}  "
                        "→ signalling data connection"
                    )
                    self._agent_ready_event.set()
                else:
                    self.logger.warning(
                        f"[Thrift/Notify] OnSystemRegistered not seen (got {received}), "
                        "signalling anyway"
                    )
                    self._agent_ready_event.set()

                # Keep the notification connection open for follow-up
                # notifications (OnThingWorxDataItemWrite, OnInternetConnect
                # state changes, OnAgentStopping at shutdown …). The agent
                # may stay quiet for minutes — only break on a REAL
                # disconnect (alive=False), never on idle timeout, otherwise
                # we tear down the data path and trap the reconnect loop.
                while not self._stopping:
                    try:
                        more, alive = await loop.run_in_executor(
                            None, self._drain_notifications_sync, conn, 60.0
                        )
                        if not alive:        # agent really disconnected
                            break
                        if more:
                            self.logger.debug(
                                f"[Thrift/Notify] Follow-up notifications: {more}"
                            )
                    except Exception:
                        break

            except asyncio.CancelledError:
                raise
            except OSError as e:
                self.logger.warning(f"[Thrift/Notify] Socket error: {e}")
            except Exception as e:
                self.logger.error(f"[Thrift/Notify] Unexpected error: {type(e).__name__}: {e}")
            finally:
                self._agent_ready_event.clear()   # agent disconnected – re-arm gate
                if conn:
                    try: conn.close()
                    except Exception: pass
                if srv:
                    try: srv.close()
                    except Exception: pass
                try: os.unlink(notify_path)
                except Exception: pass

            if not self._stopping:
                self.logger.info("[Thrift/Notify] Disconnected – waiting for agent to reconnect")
                # Also drop data connection – agent is gone
                loop2 = asyncio.get_running_loop()
                await loop2.run_in_executor(None, self._close_transport)
                self._reconnect_event.set()
                await asyncio.sleep(1)

    def _drain_notifications_sync(
        self, conn: "_socket.socket", idle_timeout: float = 5.0
    ) -> Tuple[List[str], bool]:
        """
        Read Thrift notification messages from conn and reply void to each.
        Runs in executor thread.

        Returns (received_fnames, connection_alive).
          connection_alive is TRUE  on idle timeout — socket is still open,
                                    the agent is just quiet (this is normal:
                                    after the OnAgentStarted /
                                    OnInternetConnect / OnSystemRegistered
                                    handshake the agent only notifies again
                                    on real events).
          connection_alive is FALSE on EOF / Thrift transport error / any
                                    other exception — the agent really
                                    disconnected and we should re-arm.

        Treating idle timeout as "disconnect" used to tear down the data
        connection seconds after the handshake and trap the reconnect loop
        in "Waiting for agent OnSystemRegistered ..." forever.
        """
        from thrift.transport.TSocket import TSocket as _TS
        from thrift.transport.TTransport import TBufferedTransport as _TBT
        from thrift.protocol.TBinaryProtocol import TBinaryProtocol as _TBP
        from thrift.Thrift import TMessageType, TType

        conn.settimeout(idle_timeout)
        tsock = _TS(); tsock.handle = conn
        transport = _TBT(tsock)
        proto = _TBP(transport)

        received: List[str] = []
        alive = True
        for _ in range(20):
            try:
                fname, mtype, seqid = proto.readMessageBegin()
            except (_socket.timeout, TimeoutError):
                # Idle — socket still alive, agent just has nothing to say.
                # socket.timeout is an alias for TimeoutError on Py 3.10+, but
                # we list both for older Python / thrift bridges that don't
                # alias them.
                break
            except _TTransportException as exc:
                # Thrift's TSocket.read() catches socket.error with
                # errno.ETIMEDOUT and re-raises it as
                # TTransportException(type=END_OF_FILE). On a recv timeout
                # the underlying socket is still open — only the read
                # attempt timed out. Distinguish this from a genuine EOF
                # (which would also be END_OF_FILE) via the wrapped inner
                # exception and the message text.
                inner = getattr(exc, "inner", None)
                inner_errno = getattr(inner, "errno", None) if inner is not None else None
                msg = (str(exc) + " " + str(inner)).lower()
                is_timeout = (
                    isinstance(inner, (_socket.timeout, TimeoutError))
                    or inner_errno in (_errno.ETIMEDOUT, _errno.EAGAIN, _errno.EWOULDBLOCK)
                    or "timed out" in msg
                    or "timeout" in msg
                )
                if is_timeout:
                    break   # idle — still alive
                alive = False   # genuine EOF / transport error
                break
            except Exception:
                alive = False   # any other exception = real disconnect
                break

            # skip struct body
            proto.readStructBegin()
            while True:
                _, ftype, _ = proto.readFieldBegin()
                if ftype == TType.STOP:
                    break
                proto.skip(ftype)
                proto.readFieldEnd()
            proto.readStructEnd()
            proto.readMessageEnd()

            received.append(fname)

            # reply void so the agent's blocking call returns
            if mtype == TMessageType.CALL:
                try:
                    proto.writeMessageBegin(fname, TMessageType.REPLY, seqid)
                    proto.writeStructBegin(f"{fname}_result")
                    proto.writeFieldStop()
                    proto.writeStructEnd()
                    proto.writeMessageEnd()
                    proto.trans.flush()
                except Exception:
                    alive = False
                    break

            if fname == "OnSystemRegistered":
                break   # handshake done — keep connection open for follow-ups

        return received, alive

    async def reconnect_loop_task(self) -> None:
        """
        Persistent reconnect loop with exponential back-off.

        In unix mode: waits for _agent_ready_event (set by
        notification_server_task on OnSystemRegistered) before each
        connect attempt.  This ensures /tmp/ThriftServer exists and the
        agent is fully booted before we try to connect.
        """
        delay = self.config.reconnect_interval_sec
        max_delay = min(self.config.reconnect_interval_sec * 12, 300.0)
        is_unix = self.config.transport.lower() == "unix"

        while not self._stopping:
            if self._connected:
                self._reconnect_event.clear()
                await self._reconnect_event.wait()
                if self._stopping:
                    break

            # Unix mode: wait for the agent to finish booting before connecting
            if is_unix and not self._agent_ready_event.is_set():
                self.logger.info("[Thrift] Waiting for agent OnSystemRegistered ...")
                try:
                    await asyncio.wait_for(
                        self._agent_ready_event.wait(),
                        timeout=120.0,
                    )
                except asyncio.TimeoutError:
                    self.logger.warning(
                        "[Thrift] Timed out waiting for OnSystemRegistered – "
                        "retrying notification listener"
                    )
                    continue
                if self._stopping:
                    break

            self.logger.info(f"[Thrift] Reconnecting in {delay:.0f}s ...")
            try:
                await asyncio.wait_for(self._shutdown_event.wait(), timeout=delay)
                break
            except asyncio.TimeoutError:
                pass

            if self._stopping:
                break

            success = await self.connect()
            if success:
                delay = self.config.reconnect_interval_sec
            else:
                delay = min(delay * 2.0, max_delay)

    async def auto_flush_task(self) -> None:
        """Drain the queue every flush_interval_sec."""
        while not self._stopping:
            await asyncio.sleep(self.config.flush_interval_sec)
            if self._stopping:
                break
            try:
                await self.flush()
            except asyncio.CancelledError:
                raise
            except Exception:
                self.logger.exception("[Thrift] Auto-flush error")

    async def connection_watchdog_task(self) -> None:
        """
        Periodic health ping.  Marks the connection as dropped (waking the
        reconnect loop) if the agent stops responding between flush cycles.
        """
        while not self._stopping:
            await asyncio.sleep(self.config.health_check_interval_sec)
            if self._stopping:
                break
            try:
                if not self._connected:
                    continue
                loop = asyncio.get_running_loop()
                alive = await loop.run_in_executor(None, self._ping_sync)
                if alive:
                    self._last_ping_ok = datetime.now(timezone.utc)
                    self.logger.debug(
                        f"[Thrift] Watchdog: ping OK ({self.config.host}:{self.config.port})"
                    )
                else:
                    self.logger.warning("[Thrift] Watchdog: ping failed – triggering reconnect")
                    loop2 = asyncio.get_running_loop()
                    await loop2.run_in_executor(None, self._close_transport)
                    self._total_errors += 1
                    self.metrics.record_error()
                    self._reconnect_event.set()
            except asyncio.CancelledError:
                raise
            except Exception:
                self.logger.exception("[Thrift] Watchdog error")

    async def flush(self) -> int:
        """Send all queued points to the Thrift server."""
        async with self._lock:
            if not self._queue:
                return 0
            batch = []
            while self._queue and len(batch) < self.config.batch_size:
                batch.append(self._queue.popleft())
        if not batch:
            return 0

        if not self._connected:
            # Don't block; reconnect loop will re-establish. Re-queue and return.
            async with self._lock:
                for item in reversed(batch):
                    self._queue.appendleft(item)
            return 0

        try:
            loop = asyncio.get_running_loop()
            sent, skipped = await loop.run_in_executor(None, self._send_batch_sync, batch)
            self._total_writes += sent
            if sent:
                self.logger.debug(f"[Thrift] Sent {sent} item(s), skipped {skipped}")
            return sent

        except (_TTransportException, ConnectionError, OSError) as exc:
            self.logger.warning(
                "[Thrift] Transport error during flush (will reconnect): "
                + self._format_transport_exc(exc)
            )
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, self._close_transport)
            self._total_errors += 1
            self.metrics.record_error()
            self._reconnect_event.set()
            async with self._lock:
                # Re-queue what fits; drop OLDEST on overflow so newer items
                # that arrived during flush are not silently lost.
                # appendleft into a full deque(maxlen=N) discards from the
                # right (newest first) — exactly the wrong direction here.
                free = self.config.max_queue_size - len(self._queue)
                if free < len(batch):
                    dropped = len(batch) - free
                    self.logger.warning(
                        f"[Thrift] Queue near capacity on retry; "
                        f"dropped {dropped} oldest unflushed item(s)"
                    )
                    batch = batch[dropped:]
                for item in reversed(batch):
                    self._queue.appendleft(item)
            return 0

        except Exception as exc:
            self.logger.error(f"[Thrift] Unexpected flush error ({type(exc).__name__}): {exc}")
            self._total_errors += 1
            self.metrics.record_error()
            return 0

    def get_stats(self) -> Dict[str, Any]:
        gw = self._gateway
        return {
            "host":              self.config.host,
            "port":              self.config.port,
            "transport":         self.config.transport,
            "connected":         self._connected,
            "agent_ready":       self._agent_ready_event.is_set(),
            "last_notifications": self._last_notifications,
            "gateway":           f"{gw.model}/{gw.serial}" if gw else None,
            "last_ping_ok":      self._last_ping_ok.isoformat() if self._last_ping_ok else None,
            "queue_size":        len(self._queue),
            "total_writes":      self._total_writes,
            "total_errors":      self._total_errors,
            "total_skipped":     self._total_skipped,
            "bad_tags":          sorted(self._bad_tags),
        }

#!/usr/bin/env python3
"""
main.py – entry point for the OPC-UA data collector.

Usage:
    python main.py                             # default paths, dev mode
    python main.py config.json opc_nodes.json  # custom paths, dev mode
    python main.py --service                   # service mode (systemd / NSSM)

Modes
-----
Dev mode (default):
    - Console + file logging
    - Windows console-control handler installed (graceful shutdown when
      a VS Code terminal closes)
    - run_with_watchdog wraps the app and auto-restarts on crash

Service mode (--service):
    - File logging only (no StreamHandler — service managers capture stderr
      themselves: journald on Linux, AppStdout on NSSM)
    - No Windows console-control handler (no console exists under SCM)
    - No run_with_watchdog — the service manager handles restarts via
      systemd's Restart=on-failure or Windows Service Recovery actions
"""

import argparse
import asyncio
import sys

# Windows: force the SelectorEventLoop. The default ProactorEventLoop does
# not implement loop.add_reader / loop.add_writer, which paho-mqtt (under
# aiomqtt) relies on for its socket integration. Without this, the MQTT
# publisher logs a flood of NotImplementedError tracebacks and never
# actually polls its socket — so nothing reaches the broker. SelectorEventLoop
# matches Linux behaviour. Trade-off: weaker asyncio.subprocess support, which
# this app does not use (all blocking I/O goes through run_in_executor).
# Must be set BEFORE any asyncio.run() / event loop creation.
if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

if sys.version_info >= (3, 14):
    from core.compat import fix_asyncua_python314
    fix_asyncua_python314()

from app import Application, run_with_watchdog


def _parse_args(argv):
    p = argparse.ArgumentParser(
        prog="edge-opc",
        description="Multi-protocol PLC data client",
    )
    p.add_argument(
        "config_path",
        nargs="?",
        default="config.json",
        help="Path to config.json (default: config.json)",
    )
    p.add_argument(
        "nodes_path",
        nargs="?",
        default="opc_nodes.json",
        help="Path to opc_nodes.json (default: opc_nodes.json)",
    )
    p.add_argument(
        "--service",
        action="store_true",
        help="Run in service mode: no console logging, no console-control "
             "handler, no watchdog wrapper. Use under systemd, NSSM, or any "
             "other service manager.",
    )
    return p.parse_args(argv)


if __name__ == "__main__":
    args = _parse_args(sys.argv[1:])
    if args.service:
        # Service manager owns the lifecycle; do not wrap in watchdog.
        asyncio.run(
            Application(
                args.config_path,
                args.nodes_path,
                service_mode=True,
            ).run()
        )
    else:
        run_with_watchdog(args.config_path, args.nodes_path)

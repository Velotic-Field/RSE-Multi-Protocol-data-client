"""
core/windows_signals.py
Windows-only console control handler that translates CTRL_CLOSE_EVENT,
CTRL_LOGOFF_EVENT, and CTRL_SHUTDOWN_EVENT into a graceful asyncio shutdown.

Background
----------
On Windows, asyncio cannot install a signal handler
(loop.add_signal_handler raises NotImplementedError). When the console
window closes — including a VS Code integrated terminal tab being closed —
Windows delivers CTRL_CLOSE_EVENT and gives the process a hard 5-second
deadline before TerminateProcess(). Without a Win32 console-control
handler installed, Python never gets a chance to flush queues, close
sockets cleanly, or run asyncio shutdown — the OS just reaps it, which
is why the Axeda agent then logs:
    "TConnectedClient died: SSL_read: An existing connection was forcibly
     closed by the remote host. (SSL_error_code = 5)"

This module installs SetConsoleCtrlHandler so the events arrive at our
own callback. The callback wakes the event loop via call_soon_threadsafe
and then BLOCKS the handler thread on a threading.Event until
_shutdown() finishes (or our grace timer expires). That blocking is what
keeps Windows from killing us mid-flush.

Limitations
-----------
- Windows enforces a 5 s ceiling for CTRL_CLOSE / LOGOFF / SHUTDOWN. We
  cap our wait at 4.5 s to leave a small safety margin.
- This does not protect against TerminateProcess (Task Manager
  "End task", taskkill /F, OOM kills) — those are unblockable.
- pythonw.exe has no console, so the handler is never invoked. Use a
  service wrapper (NSSM, Task Scheduler) for true detachment.
"""

from __future__ import annotations

import asyncio
import ctypes
import logging
import sys
import threading


# Win32 control event codes (from wincon.h)
_CTRL_C_EVENT        = 0
_CTRL_BREAK_EVENT    = 1
_CTRL_CLOSE_EVENT    = 2
_CTRL_LOGOFF_EVENT   = 5
_CTRL_SHUTDOWN_EVENT = 6

_EVENT_NAMES = {
    _CTRL_C_EVENT:        "CTRL_C",
    _CTRL_BREAK_EVENT:    "CTRL_BREAK",
    _CTRL_CLOSE_EVENT:    "CTRL_CLOSE",
    _CTRL_LOGOFF_EVENT:   "CTRL_LOGOFF",
    _CTRL_SHUTDOWN_EVENT: "CTRL_SHUTDOWN",
}

# Hold a reference so Python's GC does not free the trampoline while
# Windows still holds a raw function pointer to it.
_HANDLER_REF = None


def install(
    loop: asyncio.AbstractEventLoop,
    shutdown_event: asyncio.Event,
    shutdown_complete: threading.Event,
    logger: logging.Logger,
    grace_seconds: float = 4.5,
) -> bool:
    """
    Install the Windows console-control handler. No-op on non-Windows.
    Returns True if installed, False otherwise.
    """
    global _HANDLER_REF
    if sys.platform != "win32":
        return False

    HANDLER_ROUTINE = ctypes.WINFUNCTYPE(ctypes.c_bool, ctypes.c_uint)

    def _on_event(event: int) -> bool:
        name = _EVENT_NAMES.get(event, f"event {event}")
        # Wake the asyncio loop from this OS thread.
        try:
            loop.call_soon_threadsafe(
                logger.info,
                f"[Windows] {name} received, initiating shutdown...",
            )
            loop.call_soon_threadsafe(shutdown_event.set)
        except RuntimeError:
            # Loop already closed — let Windows proceed with default handling.
            return False

        # For Ctrl-C / Ctrl-Break the existing KeyboardInterrupt path also
        # works; just suppress the default handler so we own shutdown.
        if event in (_CTRL_C_EVENT, _CTRL_BREAK_EVENT):
            return True

        # CLOSE / LOGOFF / SHUTDOWN: Windows starts a ~5 s death timer the
        # moment we return from this handler. Block here until _shutdown()
        # signals completion, so writers get to flush their queues.
        shutdown_complete.wait(timeout=grace_seconds)
        return True

    _HANDLER_REF = HANDLER_ROUTINE(_on_event)

    kernel32 = ctypes.windll.kernel32
    kernel32.SetConsoleCtrlHandler.argtypes = (HANDLER_ROUTINE, ctypes.c_bool)
    kernel32.SetConsoleCtrlHandler.restype = ctypes.c_bool
    if not kernel32.SetConsoleCtrlHandler(_HANDLER_REF, True):
        logger.warning(
            "[Windows] SetConsoleCtrlHandler failed; close-event handling disabled"
        )
        return False

    logger.info(
        f"[Windows] Console control handler installed "
        f"(grace={grace_seconds:.1f}s for CLOSE/LOGOFF/SHUTDOWN)"
    )
    return True

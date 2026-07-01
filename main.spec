# =============================================================================
# main.spec — PyInstaller build specification
# Multi-Protocol PLC Data Client
#
# Build:
#   pip install pyinstaller pyinstaller-hooks-contrib
#   pyinstaller main.spec
#
# Output:
#   dist/plc-client/          ← directory bundle (--onedir, fast startup)
#   dist/plc-client/plc-client  ← the executable
#
# For a single-file executable (2–3 s slower startup, simpler to copy):
#   Change the EXE(..., exclude_binaries=True) → exclude_binaries=False
#   and remove the COLLECT() block.
#
# Expected bundle size: ~70–80 MB (onedir)
# =============================================================================

import os
import sys
from pathlib import Path
import importlib.util

block_cipher = None

# ---------------------------------------------------------------------------
# Locate asyncua data files
# ---------------------------------------------------------------------------
asyncua_spec = importlib.util.find_spec("asyncua")
asyncua_dir  = Path(asyncua_spec.origin).parent

# binary_address_space.pickle is referenced by asyncua.ua — must be bundled
asyncua_datas = []
pickle_file = asyncua_dir / "binary_address_space.pickle"
if pickle_file.exists():
    asyncua_datas.append((str(pickle_file), "asyncua"))

# ---------------------------------------------------------------------------
# Locate libsnap7.so (snap7 loads it via ctypes — not auto-detected)
# ---------------------------------------------------------------------------
snap7_binaries = []
for search_path in [
    "/usr/lib/x86_64-linux-gnu",
    "/usr/lib",
    "/usr/local/lib",
    "/lib/x86_64-linux-gnu",
]:
    for name in ("libsnap7.so.1", "libsnap7.so"):
        candidate = Path(search_path) / name
        if candidate.exists():
            snap7_binaries.append((str(candidate), "."))
            break
    if snap7_binaries:
        break

if not snap7_binaries:
    print("WARNING: libsnap7.so not found — Siemens S7 will fail at runtime.")
    print("         Install libsnap7-1 before building, or set WITH_SIEMENS=false.")

# ---------------------------------------------------------------------------
# Analysis
# ---------------------------------------------------------------------------
a = Analysis(
    ["main.py"],
    pathex=["."],
    binaries=snap7_binaries,
    datas=asyncua_datas,

    hiddenimports=[
        # --- Our own optional / dynamic imports --------------------------------
        "aiomqtt",
        "aiomqtt._client",
        "snap7",
        "snap7.client",
        "snap7.util",
        "pymodbus",
        "pymodbus.client.tcp",
        "pymodbus.client.mixin",
        "pymodbus.exceptions",
        "pymodbus.factory",
        "pymodbus.pdu",
        "pymodbus.framer.socket_framer",
        "influxdb_client",
        "influxdb_client.client.write_api",
        "influxdb_client.domain.write_precision",
        "thrift.transport.TSocket",
        "thrift.transport.TSSLSocket",
        "thrift.transport.TTransport",
        "thrift.transport.TPipeTransport",
        "thrift.transport.THttpClient",
        "thrift.protocol.TBinaryProtocol",
        "thrift.Thrift",

        # --- asyncua internals dynamically loaded by the client ----------------
        "asyncua.ua",
        "asyncua.ua.uatypes",
        "asyncua.ua.uaprotocol_auto",
        "asyncua.ua.uaprotocol_hand",
        "asyncua.ua.ua_binary",
        "asyncua.ua.object_ids",
        "asyncua.ua.status_codes",
        "asyncua.common",
        "asyncua.common.subscription",
        "asyncua.common.manage_nodes",
        "asyncua.common.node",
        "asyncua.common.connection",
        "asyncua.common.session",
        "asyncua.client",
        "asyncua.client.client",
        "asyncua.client.ua_client",
        "asyncua.crypto",
        "asyncua.crypto.security_policies",
        "asyncua.crypto.uacrypto",
        "asyncua.crypto.validator",

        # --- aiohttp extras often missed ----------------------------------------
        "aiohttp.web",
        "aiohttp.web_runner",
        "aiohttp.web_app",
        "aiohttp.web_request",
        "aiohttp.web_response",
        "aiohttp.web_routedef",
        "aiohttp.web_server",
        "aiohttp.connector",

        # --- stdlib async / platform modules sometimes missed ------------------
        "asyncio.runners",
        "asyncio.events",
        "asyncio.base_events",
        "importlib.metadata",
        "email.mime.text",
        "email.mime.multipart",
    ],

    # pyinstaller-hooks-contrib provides community hooks for asyncua and others
    # (installed automatically with: pip install pyinstaller-hooks-contrib)
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],

    # NOTE — asyncua.server cannot be excluded here.
    # asyncua/__init__.py has a hard top-level import of asyncua.server, so
    # listing it in excludes causes:
    #   ModuleNotFoundError: No module named 'asyncua.server'
    # at bundle startup before any application code runs.
    #
    # The Dockerfile approach (deleting asyncua/server/ from disk after pip
    # install) works because it removes files before Python ever runs.
    # PyInstaller excludes work at graph-analysis time; if an *included* module
    # imports an excluded one, the bundle is simply broken.
    #
    # PyInstaller only bundles what it can reach via static import tracing, so
    # the heavy asyncua.server.standard_address_space generated code is NOT
    # pulled in automatically — asyncua.server's footprint in the bundle is
    # much smaller than the full on-disk directory.
    #
    # NOTE — do NOT list "distutils" on Python 3.12+.  distutils was removed
    # from the stdlib; setuptools vendors it and PyInstaller's own
    # hook-distutils.py aliases it.  Listing it here produces:
    #   ValueError: Target module "distutils" already imported as "ExcludedModule('distutils',)"
    # lib2to3 was dropped in Python 3.13 — also nothing to exclude.
    #
    # NOTE — scientific stack exclusion.
    # influxdb_client/extras.py and influxdb_client/client/write/point.py
    # contain `import numpy` / `import pandas` inside try/except blocks for an
    # optional DataFrame integration we do not use. PyInstaller's static
    # analysis can't tell the imports are optional and bundles numpy+pandas+
    # scipy. On Fedora this drags in flexiblas (Fedora's BLAS abstraction
    # layer), which then fails at startup with:
    #   "flexiblas Failed to load the BLAS fallback library. Abort!"
    # because PyInstaller bundled the flexiblas wrapper but not the BLAS
    # backend .so it dispatches to.
    #
    # The app does no numerical computing — exclude the whole scientific
    # stack. influxdb_client falls back to its non-DataFrame code path
    # automatically (the try/except is there for exactly this case).
    excludes=[
        "tkinter",
        "unittest",
        "pydoc",
        "xmlrpc",
        # Scientific stack pulled in via influxdb_client optional features
        "numpy",
        "pandas",
        "scipy",
        "matplotlib",
        # influxdb_client's DataFrame helpers — explicit exclude so the
        # static analyzer doesn't try to follow the optional imports.
        "influxdb_client.extras",
        "influxdb_client.client.flux_table.FluxStructureEncoder",
        # Common scientific extras that sometimes get pulled transitively
        "IPython",
        "jupyter",
        "notebook",
        "PIL",
        "sympy",
    ],

    win_no_prefer_redirects=False,
    win_private_assemblies=False,
    cipher=block_cipher,
    noarchive=False,
)

pyz = PYZ(a.pure, a.zipped_data, cipher=block_cipher)

# ---------------------------------------------------------------------------
# Executable + collection
# ---------------------------------------------------------------------------
exe = EXE(
    pyz,
    a.scripts,
    [],
    exclude_binaries=True,   # set False + remove COLLECT for single-file mode
    name="plc-client",
    debug=False,
    bootloader_ignore_signals=False,
    strip=True,              # strip debug symbols from .so files
    upx=False,               # UPX is slow and can break some .so files
    console=True,
    icon=None,
)

coll = COLLECT(
    exe,
    a.binaries,
    a.zipfiles,
    a.datas,
    strip=True,
    upx=False,
    upx_exclude=[],
    name="plc-client",
)

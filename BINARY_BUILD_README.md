# Binary build options

## TL;DR

| Approach | What runs | Docker size | Build time | Complexity |
|---|---|---|---|---|
| Python + slim image (`Dockerfile`) | Python 3.12 interpreter | **~205 MB** | 2 min | ✅ Done |
| PyInstaller bundle (`Dockerfile.pyinstaller`) | Bundled Python interpreter | **~155 MB** | 5 min | Medium |
| Nuitka native binary | Native C binary, no Python | **~130 MB** | 30–60 min | High |

The biggest win (900 MB → 205 MB) is already done via the multi-stage Python
image. Going further to a binary saves another 50–75 MB at the cost of
build-time complexity.

---

## Option 1 — PyInstaller

PyInstaller is **not a compiler**. It bundles the Python interpreter, all
`.py` files (as bytecode), and all native `.so` extensions into a single
directory. The result requires no Python installation on the target machine,
but the Python runtime is still inside the bundle.

### What the bundle contains (~75 MB)

| Component | Size | Notes |
|---|---|---|
| Python 3.12 interpreter | ~5 MB | libpython3.12.so.1.0 |
| `cryptography._rust.abi3.so` | ~13 MB | Rust extension — cannot be compiled |
| `aiohttp` C extensions | ~5 MB | 4 `.so` files |
| `asyncua` bytecode | ~7 MB | server stripped, ~12 MB without |
| `asyncua/binary_address_space.pickle` | ~8 MB | UA type definitions |
| All other packages | ~35 MB | asyncio, aiohttp, thrift, … |
| App source (bytecode) | ~0.5 MB | |

### Build

```bash
# Install build tools (once)
pip install pyinstaller pyinstaller-hooks-contrib

# Build the bundle (outputs to dist/plc-client/)
pyinstaller main.spec

# Test the result
./dist/plc-client/plc-client --version
./dist/plc-client/plc-client --check   # validate config without running
```

### Docker usage

```bash
docker build -f Dockerfile.pyinstaller -t plc-client:binary .
```

Runtime base is `debian:12-slim` — no Python installed. Only
`libgcc-s1` (for the Rust `.so`) and `libsnap7-1` (for Siemens) are needed.

### Known issues and fixes

| Issue | Cause | Fix in `main.spec` |
|---|---|---|
| `ModuleNotFoundError: aiomqtt` | Dynamic import inside `try:` | Listed in `hiddenimports` |
| `ModuleNotFoundError: snap7` | Dynamic import inside `try:` | Listed in `hiddenimports` |
| `libsnap7.so not found` | ctypes loads it at runtime | Bundled via `binaries=` |
| `asyncua pickle not found` | Data file, not a Python import | Bundled via `datas=` |
| asyncua protocol errors | Missing `uaprotocol_auto` etc. | Listed in `hiddenimports` |
| `ModuleNotFoundError: asyncua.server` at startup | `asyncua/__init__.py` has a hard top-level import of `asyncua.server` — listing it in `excludes` breaks the bundle | Do **not** list `asyncua.server` in `excludes`. PyInstaller only bundles what it traces statically, so the heavy generated code (`standard_address_space.py`) is not pulled in automatically. |
| `ValueError: Target module "distutils" already imported as ExcludedModule` | Python 3.12+ removed `distutils` from stdlib; PyInstaller's own hook re-aliases the setuptools-vendored copy — conflicting with an explicit exclude | Do **not** list `distutils` in `excludes`. |
| `flexiblas Failed to load the BLAS fallback library. Abort!` at startup (Fedora / RHEL) | `influxdb_client` has optional `try: import numpy` blocks for DataFrame helpers. PyInstaller can't tell they're optional and bundles numpy → flexiblas wrapper → no BLAS backend in the bundle → flexiblas aborts at import time. | Exclude the scientific stack in `main.spec`: `numpy`, `pandas`, `scipy`, `matplotlib`, `influxdb_client.extras`. The non-DataFrame code path in `influxdb_client` works without numpy. |

### Single-file mode

`main.spec` produces a **directory** (`dist/plc-client/`). This starts
instantly. For a single executable (useful for bare-metal deployment):

1. In `main.spec`, change `EXE(... exclude_binaries=True)` → `exclude_binaries=False`
2. Remove the `COLLECT()` block entirely
3. Rebuild

The single file is the same size but **unpacks to a temp directory at each
startup** (~2–3 second overhead). Not ideal for Docker.

---

## Option 2 — Nuitka (true native binary)

Nuitka translates Python source to C, then compiles it with `gcc`. The result
is a genuine native binary — no Python interpreter in the output at all.

### Advantages over PyInstaller

- Smaller final binary (C code is more compact than Python bytecode + interpreter)
- Faster startup (no temp dir extraction)
- 10–20% faster execution (mostly irrelevant for I/O-bound OPC-UA polling)
- Harder to reverse-engineer

### Build command

```bash
pip install nuitka

python -m nuitka \
    --standalone \
    --onefile \
    --follow-imports \
    --enable-plugin=asyncio \
    --include-data-file="$(python3 -c 'import asyncua,os; print(os.path.dirname(asyncua.__file__))')/binary_address_space.pickle=asyncua/" \
    --include-package=asyncua \
    --include-package=aiohttp \
    --include-package=aiosqlite \
    --include-package=aiomqtt \
    --include-package=pymodbus \
    --include-package=influxdb_client \
    --include-package=thrift \
    --include-package=snap7 \
    --noinclude-pytest-mode=nofollow \
    --output-dir=dist-nuitka \
    --output-filename=plc-client \
    main.py
```

### Caveats

1. **Build time**: 30–60 minutes on a typical machine. C compilation is slow.
2. **Requires gcc in the builder**: `apt-get install gcc g++ patchelf ccache`
3. **Native `.so` extensions are not compiled** — `cryptography._rust.abi3.so`
   and `aiohttp` C extensions are bundled as-is (same as PyInstaller).
4. **asyncua dynamic imports** need `--include-package=asyncua` to pull in
   all submodules — Nuitka does not trace them automatically.
5. **libsnap7** is still a ctypes runtime dependency (a system `.so`).
6. **Not tested with this specific app** — asyncua's internal use of
   `importlib.import_module()` for UA type factories may need additional
   `--include-module=` flags discovered by iterative testing.

### Nuitka Docker build (sketch)

```dockerfile
FROM python:3.12-slim-bookworm AS builder
RUN apt-get update && apt-get install -y gcc g++ patchelf libssl-dev libffi-dev libsnap7-1
RUN pip install nuitka pyinstaller-hooks-contrib  # hooks-contrib helps Nuitka too
COPY . .
RUN python -m nuitka --standalone --onefile \
    --enable-plugin=asyncio \
    ... (see flags above) \
    main.py

FROM debian:12-slim
RUN apt-get update && apt-get install -y libgcc-s1 libsnap7-1 && rm -rf /var/lib/apt/lists/*
COPY --from=builder /build/main.dist/plc-client /app/plc-client
ENTRYPOINT ["/app/plc-client"]
```

---

## Size floor: what cannot be reduced further

Regardless of the tool, these components must always be in the image:

| Component | Size | Why it can't be removed |
|---|---|---|
| `cryptography._rust.abi3.so` | 13 MB | Rust ABI binary — cannot be compiled to C |
| `aiohttp` C extensions | 5 MB | CPython ABI binaries |
| `asyncua/binary_address_space.pickle` | 8 MB | UA type data loaded at runtime |
| `libsnap7.so` | 2 MB | System library, required by python-snap7 ctypes |
| Debian base OS | 80 MB | Minimum to run glibc binaries |
| Python interpreter (PyInstaller only) | 5 MB | Bundled runtime |
| **Floor (Nuitka)** | **~115 MB** | |
| **Floor (PyInstaller)** | **~120 MB** | |

The 80 MB Debian base is the biggest immovable cost. Scratch or Alpine would
break the glibc-linked `.so` files.

---

## Recommendation

| Use case | Recommendation |
|---|---|
| Docker on server | **Stay with `Dockerfile`** (~205 MB) — already optimised, simple maintenance |
| Docker with tight size budget | **`Dockerfile.pyinstaller`** (~155 MB) — extra 50 MB saving, medium effort |
| Bare-metal edge device (no Python) | **PyInstaller `--onefile`** — single executable, copy & run |
| Maximum security / smallest binary | **Nuitka** — accept the 30–60 min build time |
| Raspberry Pi / ARM edge | **PyInstaller** — Nuitka cross-compilation is complex |

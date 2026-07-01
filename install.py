#!/usr/bin/env python3
"""
install.py – Installation helper for the Multi-Protocol PLC Data Client.

What it does
------------
1.  Checks Python version (≥ 3.10)
2.  Creates a virtual environment  (.venv/)
3.  Installs Python packages from requirements.txt
4.  Creates required data / log directories (reads paths from config.json)
5.  Validates that all required config / node files exist
6.  Runs a quick import smoke-test of the installed packages
7.  (Linux)   Offers to install a systemd service
8.  (Windows) Offers to create a launcher batch file and optional Task Scheduler entry

Run with the system Python BEFORE activating any venv:
    python install.py               # full interactive install
    python install.py --check       # validation only (no install)
    python install.py --no-venv     # skip venv, install into current environment
    python install.py --unattended  # non-interactive, accept all defaults
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import subprocess
import sys
import textwrap
from pathlib import Path

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

MIN_PYTHON = (3, 10)
VENV_DIR   = Path(".venv")
SCRIPT_DIR = Path(__file__).parent.resolve()
CONFIG_FILE = SCRIPT_DIR / "config.json"
IS_WINDOWS  = platform.system() == "Windows"
IS_LINUX    = platform.system() == "Linux"

# Packages split by feature flag in config.json. Both the "mqtt" subscriber
# and the "mqtt_publisher" sink share the same aiomqtt dependency — list it
# under both so enabling either one installs it. pip with --upgrade is
# idempotent, so a second call is a fast no-op.
OPTIONAL_PACKAGES: dict[str, list[str]] = {
    "siemens":        ["python-snap7"],
    "influxdb":       ["influxdb-client"],
    "thrift":         ["thrift"],
    "modbus":         ["pymodbus"],
    "mqtt":           ["aiomqtt"],
    "mqtt_publisher": ["aiomqtt"],
}

CORE_PACKAGES = ["asyncua", "aiohttp"]

# Colour helpers (disabled on Windows unless ANSICON / WT is detected)
_USE_COLOUR = not IS_WINDOWS or os.environ.get("WT_SESSION") or os.environ.get("ANSICON")

def _c(text: str, code: str) -> str:
    return f"\033[{code}m{text}\033[0m" if _USE_COLOUR else text

def ok(msg):   print(_c(f"  ✓  {msg}", "32"))
def warn(msg): print(_c(f"  ⚠  {msg}", "33"))
def err(msg):  print(_c(f"  ✗  {msg}", "31"))
def info(msg): print(f"     {msg}")
def hdr(msg):  print(_c(f"\n{'─' * 60}\n  {msg}\n{'─' * 60}", "36"))


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def run(cmd: list[str], check: bool = True, capture: bool = False) -> subprocess.CompletedProcess:
    kwargs: dict = {"check": check}
    if capture:
        kwargs.update({"stdout": subprocess.PIPE, "stderr": subprocess.PIPE, "text": True})
    return subprocess.run(cmd, **kwargs)


def venv_python() -> Path:
    """Return path to the Python executable inside the venv."""
    if IS_WINDOWS:
        return VENV_DIR / "Scripts" / "python.exe"
    return VENV_DIR / "bin" / "python"


def venv_pip() -> Path:
    if IS_WINDOWS:
        return VENV_DIR / "Scripts" / "pip.exe"
    return VENV_DIR / "bin" / "pip"


def ask(question: str, default: bool = True, unattended: bool = False) -> bool:
    if unattended:
        return default
    hint = "[Y/n]" if default else "[y/N]"
    ans = input(f"  {question} {hint}: ").strip().lower()
    if ans == "":
        return default
    return ans in ("y", "yes")


def load_config() -> dict:
    if not CONFIG_FILE.exists():
        return {}
    try:
        return json.loads(CONFIG_FILE.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        warn(f"config.json parse error: {exc}")
        return {}


# ---------------------------------------------------------------------------
# Steps
# ---------------------------------------------------------------------------

def step_python_version() -> bool:
    hdr("Step 1 – Python version check")
    ver = sys.version_info
    info(f"Python {ver.major}.{ver.minor}.{ver.micro}  ({sys.executable})")
    if ver < MIN_PYTHON:
        err(f"Python {MIN_PYTHON[0]}.{MIN_PYTHON[1]}+ required. "
            f"Please upgrade: https://www.python.org/downloads/")
        return False
    ok(f"Python {ver.major}.{ver.minor} meets minimum requirement ({MIN_PYTHON[0]}.{MIN_PYTHON[1]}+)")
    return True


def step_venv(skip_venv: bool) -> tuple[bool, Path]:
    """Create venv. Returns (success, python_executable)."""
    hdr("Step 2 – Virtual environment")

    if skip_venv:
        warn("--no-venv: using current Python interpreter")
        info(f"Python: {sys.executable}")
        return True, Path(sys.executable)

    if VENV_DIR.exists():
        py = venv_python()
        if py.exists():
            ok(f"Virtual environment already exists at {VENV_DIR}/")
            return True, py
        warn(f"{VENV_DIR}/ exists but looks broken – recreating")
        shutil.rmtree(VENV_DIR)

    info(f"Creating virtual environment in {VENV_DIR}/  …")
    result = run([sys.executable, "-m", "venv", str(VENV_DIR)], check=False)
    if result.returncode != 0:
        err("Failed to create virtual environment")
        info("Try:  python -m ensurepip --upgrade")
        return False, Path(sys.executable)

    ok(f"Virtual environment created: {VENV_DIR}/")
    return True, venv_python()


def step_install_packages(python: Path, config: dict, unattended: bool) -> bool:
    hdr("Step 3 – Package installation")

    pip = [str(python), "-m", "pip", "install", "--upgrade"]

    # Always upgrade pip first
    info("Upgrading pip …")
    run(pip + ["pip"], check=False)

    # Core packages
    info(f"Installing core packages: {', '.join(CORE_PACKAGES)}")
    result = run(pip + CORE_PACKAGES, check=False)
    if result.returncode != 0:
        err("Core package installation failed")
        return False
    ok("Core packages installed")

    # Optional packages based on config
    installed_optional = []
    skipped_optional = []

    for feature, packages in OPTIONAL_PACKAGES.items():
        enabled = config.get(feature, {}).get("enabled", False)
        if enabled:
            info(f"Installing {feature} packages: {', '.join(packages)}")
            result = run(pip + packages, check=False)
            if result.returncode != 0:
                warn(f"{feature} package install failed – continuing")
            else:
                ok(f"{feature} packages installed: {', '.join(packages)}")
                installed_optional.extend(packages)
        else:
            skipped_optional.extend(packages)

    if skipped_optional:
        info(f"Skipped (feature disabled): {', '.join(skipped_optional)}")
        info("Enable the feature in config.json and re-run install.py to add them")

    return True


def step_directories(config: dict) -> bool:
    hdr("Step 4 – Directory setup")

    dirs_to_create: list[Path] = []

    # Always create logs/
    log_file = config.get("logging", {}).get("file", "logs/opcua.log")
    dirs_to_create.append(Path(log_file).parent)

    # data/ directories from enabled sinks
    for key, sub_key in [("database", "file"), ("csv", "file")]:
        if config.get(key, {}).get("enabled", False):
            file_path = config[key].get(sub_key, "")
            if file_path:
                dirs_to_create.append(Path(file_path).parent)

    if config.get("health", {}).get("json_export_enabled", False):
        export_dir = config["health"].get("json_export_dir", "data/health")
        dirs_to_create.append(Path(export_dir))

    # Default data dir always
    dirs_to_create.append(SCRIPT_DIR / "data")

    created, existing, skipped = [], [], []
    for d in dict.fromkeys(dirs_to_create):  # deduplicate, preserve order
        if d == Path("."):
            continue
        if d.exists():
            existing.append(d)
        else:
            try:
                d.mkdir(parents=True, exist_ok=True)
                created.append(d)
            except OSError as exc:
                warn(f"Could not create {d}: {exc}")
                skipped.append(d)

    for d in created:
        ok(f"Created:  {d}")
    for d in existing:
        info(f"Exists:   {d}")
    for d in skipped:
        warn(f"Skipped:  {d}  (create manually or check permissions)")

    return True


def step_validate_files() -> bool:
    hdr("Step 5 – Configuration file validation")

    required = [
        (CONFIG_FILE, "Main config", True),
        (SCRIPT_DIR / "opc_nodes.json", "OPC-UA node list", True),
        (SCRIPT_DIR / "siemens_nodes.json", "Siemens S7 node list", False),
        (SCRIPT_DIR / "modbus_tags.json", "Modbus tag list", False),
    ]

    all_ok = True
    config = load_config()

    for path, label, mandatory in required:
        if path.exists():
            # Quick JSON parse check
            try:
                json.loads(path.read_text(encoding="utf-8"))
                ok(f"{label}: {path.name}")
            except json.JSONDecodeError as exc:
                err(f"{label}: {path.name}  ← JSON parse error: {exc}")
                all_ok = False
        else:
            if mandatory:
                err(f"{label}: {path.name}  ← NOT FOUND (required)")
                all_ok = False
            else:
                # Only warn if the corresponding feature is enabled
                feature = path.stem.split("_")[0]   # "siemens", "modbus"
                if config.get(feature, {}).get("enabled", False):
                    warn(f"{label}: {path.name}  ← NOT FOUND (feature enabled in config)")
                else:
                    info(f"{label}: {path.name}  (not present – feature disabled)")

    if not all_ok:
        err("Fix missing/invalid files before running the application")

    return all_ok


def step_smoke_test(python: Path, config: dict) -> bool:
    hdr("Step 6 – Import smoke test")

    mqtt_needed = (
        config.get("mqtt", {}).get("enabled", False)
        or config.get("mqtt_publisher", {}).get("enabled", False)
    )

    tests = [
        ("asyncua",         "OPC-UA (asyncua)",    True),
        ("aiohttp",         "REST server (aiohttp)", True),
        ("snap7",           "Siemens S7 (python-snap7)", config.get("siemens", {}).get("enabled", False)),
        ("pymodbus",        "Modbus TCP (pymodbus)", config.get("modbus", {}).get("enabled", False)),
        ("aiomqtt",         "MQTT subscriber + publisher (aiomqtt)", mqtt_needed),
        ("influxdb_client", "InfluxDB (influxdb-client)", config.get("influxdb", {}).get("enabled", False)),
        ("thrift",          "Thrift (thrift)", config.get("thrift", {}).get("enabled", False)),
    ]

    all_ok = True
    for module, label, required in tests:
        result = run(
            [str(python), "-c", f"import {module}"],
            check=False, capture=True
        )
        if result.returncode == 0:
            ok(f"{label}")
        elif required:
            err(f"{label}  ← import failed")
            all_ok = False
        else:
            info(f"{label}  (not installed – feature disabled)")

    return all_ok


# ---------------------------------------------------------------------------
# Platform-specific launchers
# ---------------------------------------------------------------------------

def step_linux_service(python: Path, unattended: bool) -> None:
    hdr("Step 7 – systemd service (Linux)")

    service_name = "plc-data-client"
    service_path = Path(f"/etc/systemd/system/{service_name}.service")
    work_dir = SCRIPT_DIR
    exec_start = f"{python.resolve()} {(work_dir / 'main.py').resolve()}"

    service_content = textwrap.dedent(f"""\
        [Unit]
        Description=Multi-Protocol PLC Data Client
        After=network.target
        StartLimitIntervalSec=0

        [Service]
        Type=simple
        WorkingDirectory={work_dir}
        ExecStart={exec_start}
        Restart=on-failure
        RestartSec=10
        StandardOutput=journal
        StandardError=journal
        SyslogIdentifier={service_name}

        [Install]
        WantedBy=multi-user.target
    """)

    if os.geteuid() != 0:
        warn("Not running as root – cannot install systemd service automatically")
        info("To install manually, create the service file and run:")
        info(f"  sudo tee /etc/systemd/system/{service_name}.service << 'EOF'")
        print(service_content)
        info("EOF")
        info(f"  sudo systemctl daemon-reload")
        info(f"  sudo systemctl enable --now {service_name}")
        return

    if not ask(f"Install systemd service '{service_name}'?", default=False, unattended=unattended):
        info("Skipping systemd service installation")
        return

    service_path.write_text(service_content, encoding="utf-8")
    run(["systemctl", "daemon-reload"], check=False)
    ok(f"Service file written: {service_path}")
    info(f"Enable and start with:")
    info(f"  sudo systemctl enable --now {service_name}")
    info(f"  journalctl -u {service_name} -f")


def step_windows_launcher(python: Path) -> None:
    hdr("Step 7 – Windows launcher")

    bat_path = SCRIPT_DIR / "start_plc_client.bat"
    bat_content = textwrap.dedent(f"""\
        @echo off
        cd /d "{SCRIPT_DIR}"
        "{python.resolve()}" main.py
        pause
    """)
    bat_path.write_text(bat_content, encoding="utf-8")
    ok(f"Launcher created: {bat_path}")

    # Task Scheduler hint
    task_name = "PLCDataClient"
    task_xml_path = SCRIPT_DIR / f"{task_name}.xml"
    task_xml = textwrap.dedent(f"""\
        <?xml version="1.0" encoding="UTF-16"?>
        <Task version="1.4" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
          <Triggers>
            <BootTrigger><Enabled>true</Enabled></BootTrigger>
          </Triggers>
          <Settings>
            <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>
            <ExecutionTimeLimit>PT0S</ExecutionTimeLimit>
            <RestartCount>5</RestartCount>
            <RestartInterval>PT1M</RestartInterval>
          </Settings>
          <Actions Context="Author">
            <Exec>
              <Command>{python.resolve()}</Command>
              <Arguments>main.py</Arguments>
              <WorkingDirectory>{SCRIPT_DIR}</WorkingDirectory>
            </Exec>
          </Actions>
        </Task>
    """)
    task_xml_path.write_text(task_xml, encoding="utf-8")
    ok(f"Task Scheduler XML created: {task_xml_path}")
    info("To register the scheduled task (run as Administrator):")
    info(f'  schtasks /create /xml "{task_xml_path}" /tn "{task_name}" /f')
    info(f'  schtasks /run /tn "{task_name}"')


# ---------------------------------------------------------------------------
# Check-only mode
# ---------------------------------------------------------------------------

def run_check_only() -> int:
    hdr("Check-only mode – validating existing installation")
    config = load_config()

    # Python version
    ver = sys.version_info
    if ver >= MIN_PYTHON:
        ok(f"Python {ver.major}.{ver.minor}.{ver.micro}")
    else:
        err(f"Python {ver.major}.{ver.minor} is below minimum {MIN_PYTHON[0]}.{MIN_PYTHON[1]}")

    # Venv
    py = venv_python()
    if py.exists():
        ok(f"Virtual environment: {VENV_DIR}/")
    else:
        warn(f"No virtual environment found at {VENV_DIR}/")
        py = Path(sys.executable)

    # Files
    all_files_ok = step_validate_files()

    # Imports
    all_imports_ok = step_smoke_test(py, config)

    return 0 if (all_files_ok and all_imports_ok) else 1


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> int:
    parser = argparse.ArgumentParser(
        description="Install the Multi-Protocol PLC Data Client"
    )
    parser.add_argument("--check",      action="store_true", help="Validate only – no changes")
    parser.add_argument("--no-venv",    action="store_true", help="Skip venv, use current Python")
    parser.add_argument("--unattended", action="store_true", help="Non-interactive, accept defaults")
    args = parser.parse_args()

    os.chdir(SCRIPT_DIR)

    print(_c("\n╔══════════════════════════════════════════════════════════╗", "36"))
    print(_c( "║    Multi-Protocol PLC Data Client – Installer            ║", "36"))
    print(_c( "╚══════════════════════════════════════════════════════════╝", "36"))
    print(f"\n  Platform : {platform.system()} {platform.release()}")
    print(f"  Install dir: {SCRIPT_DIR}\n")

    if args.check:
        return run_check_only()

    config = load_config()

    # Step 1 – Python version
    if not step_python_version():
        return 1

    # Step 2 – venv
    venv_ok, python = step_venv(skip_venv=args.no_venv)
    if not venv_ok:
        return 1

    # Step 3 – packages
    if not step_install_packages(python, config, args.unattended):
        return 1

    # Step 4 – directories
    step_directories(config)

    # Step 5 – file validation
    files_ok = step_validate_files()

    # Step 6 – smoke test
    imports_ok = step_smoke_test(python, config)

    # Step 7 – launcher / service
    if IS_LINUX:
        step_linux_service(python, args.unattended)
    elif IS_WINDOWS:
        step_windows_launcher(python)

    # Summary
    hdr("Installation summary")
    if files_ok and imports_ok:
        ok("Installation complete!")
        print()
        if IS_WINDOWS:
            info(f"Run the application:")
            info(f"  .venv\\Scripts\\python main.py")
            info(f"  – or double-click start_plc_client.bat")
        else:
            info(f"Activate venv and run:")
            info(f"  source .venv/bin/activate")
            info(f"  python main.py")
        print()
        info("Validate any time with:")
        info("  python install.py --check")
        return 0
    else:
        warn("Installation completed with warnings – check messages above")
        return 1


if __name__ == "__main__":
    sys.exit(main())

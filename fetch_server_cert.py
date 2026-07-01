#!/usr/bin/env python3
"""
fetch_server_cert.py
====================
Downloads the OPC-UA server certificate from Kepware / any OPC-UA server
WITHOUT creating a session — uses only the discovery-level GetEndpoints
service which works even on servers with strict security.

Usage
-----
    python3 fetch_server_cert.py --url opc.tcp://192.168.1.100:49320
    python3 fetch_server_cert.py --url opc.tcp://192.168.1.100:49320 --out-dir ./certs

Dependencies
------------
    pip install asyncua cryptography
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from contextlib import suppress
from pathlib import Path

try:
    from asyncua import Client
except ImportError:
    print("[ERROR] asyncua not installed.  Run:  pip install asyncua")
    sys.exit(1)

try:
    from cryptography.x509 import load_der_x509_certificate, SubjectAlternativeName
    from cryptography.hazmat.primitives.serialization import Encoding
except ImportError:
    print("[ERROR] cryptography not installed.  Run:  pip install cryptography")
    sys.exit(1)


async def fetch(url: str, out_dir: Path, timeout: int) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "server.pem"

    print(f"\nConnecting to {url} (discovery — no session required) ...")

    client = Client(url=url, timeout=timeout)

    # Open only TCP + secure channel — no CreateSession / ActivateSession.
    # GetEndpoints is a pure discovery call; it works at this level even on
    # servers that reject anonymous sessions with BadSecurityChecksFailed.
    await client.connect_socket()
    await client.send_hello()
    await client.open_secure_channel()

    try:
        print("  OK  Secure channel open")
        endpoints = await client.get_endpoints()
    finally:
        with suppress(Exception):
            await client.close_secure_channel()
        with suppress(Exception):
            await client.disconnect_socket()

    if not endpoints:
        raise RuntimeError("Server returned no endpoints.")

    print(f"  OK  Received {len(endpoints)} endpoint(s)")

    # Every endpoint descriptor carries the server certificate in DER format.
    # Pick the first one that actually has a cert (NoSecurity endpoints may
    # have an empty ServerCertificate field).
    der_bytes = None
    for ep in endpoints:
        raw = ep.ServerCertificate
        if raw and len(bytes(raw)) > 64:
            der_bytes = bytes(raw)
            policy = ep.SecurityPolicyUri.split("#")[-1]
            print(f"  OK  Certificate found in endpoint: {policy} / {ep.SecurityMode}")
            break

    if not der_bytes:
        raise RuntimeError(
            "No certificate found in any endpoint.\n"
            "  Kepware may have security completely disabled.\n"
            "  Export it manually via:\n"
            "    Kepware OPC UA Configuration Manager\n"
            "      -> Server -> View Certificate -> Export"
        )

    # Parse and display cert details
    cert = load_der_x509_certificate(der_bytes)
    print("\n  Server certificate details:")
    print(f"    Subject   : {cert.subject.rfc4514_string()}")
    print(f"    Issuer    : {cert.issuer.rfc4514_string()}")
    print(f"    Valid from: {cert.not_valid_before_utc.strftime('%Y-%m-%d')}")
    print(f"    Valid to  : {cert.not_valid_after_utc.strftime('%Y-%m-%d')}")
    print(f"    Serial    : {cert.serial_number:X}")
    try:
        san = cert.extensions.get_extension_for_class(SubjectAlternativeName)
        print(f"    SAN       : {', '.join(str(v) for v in san.value)}")
    except Exception:
        pass

    out_path.write_bytes(cert.public_bytes(Encoding.PEM))
    return out_path


def main() -> None:
    p = argparse.ArgumentParser(
        description="Download the OPC-UA server certificate (no session needed)."
    )
    p.add_argument("--url", "-u", required=True, metavar="URL",
                   help="OPC-UA endpoint, e.g. opc.tcp://192.168.1.100:49320")
    p.add_argument("--out-dir", "-d", default="certs", metavar="DIR",
                   help="Output directory (default: ./certs)")
    p.add_argument("--timeout", "-t", type=int, default=10, metavar="SEC",
                   help="Connection timeout in seconds (default: 10)")
    args = p.parse_args()

    out_dir = Path(args.out_dir)

    print("=" * 55)
    print(" OPC-UA Server Certificate Fetcher")
    print("=" * 55)

    try:
        saved = asyncio.run(fetch(args.url, out_dir, args.timeout))
        print(f"\n  OK  Saved: {saved.resolve()}")
        print(f"""
Next steps
----------
1. Use server.pem as server_cert in config.json:

   "security": {{
     "mode": "cert",
     "policy": "Basic256Sha256",
     "security_mode": "SignAndEncrypt",
     "client_cert": "certs/client.pem",
     "client_key":  "certs/client.key",
     "server_cert": "{saved.resolve()}"
   }}

2. Import YOUR client.pem into Kepware's trusted-client store:
     Kepware OPC UA Configuration Manager
       -> Trusted Clients -> Import -> select client.pem
""")

    except Exception as e:
        print(f"\n[ERROR] {type(e).__name__}: {e}")
        print("""
If automatic fetch fails, export the certificate manually from Kepware:
  1. Open Kepware OPC UA Configuration Manager (system tray icon)
  2. Go to:  Server  ->  View Certificate  ->  Export
  3. Save as server.der, then convert:
       openssl x509 -in server.der -inform DER -out certs/server.pem -outform PEM
""")
        sys.exit(1)


if __name__ == "__main__":
    main()

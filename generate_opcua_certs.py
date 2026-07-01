#!/usr/bin/env python3
"""
generate_opcua_certs.py
=======================
Generates OPC-UA client certificate + private key using asyncua's own
internal certificate generator — guaranteeing the exact file format
asyncua expects.

File formats produced (asyncua native):
    client.der   — client certificate  (DER binary)  → "client_cert" in config.json
    client.pem   — private key         (PEM text)    → "client_key"  in config.json

Usage
-----
    python3 generate_opcua_certs.py --app-uri urn:MyGateway:client --out-dir ./certs

    # With custom names:
    python3 generate_opcua_certs.py \\
        --app-uri   "urn:IoTGateway:CFA810" \\
        --app-name  "IoT Gateway CFA-810" \\
        --org       "My Company GmbH" \\
        --country   DE \\
        --out-dir   /opt/client/certs

Dependencies
------------
    pip install asyncua  (already required for the gateway)

After running
-------------
1. Import client.der into Kepware's trusted-client store:
     Kepware OPC UA Configuration Manager → Trusted Clients → Import
2. Update config.json:
     "client_cert": "certs/client.der",
     "client_key":  "certs/client.pem"
"""

from __future__ import annotations

import argparse
import asyncio
import socket
import sys
from pathlib import Path

try:
    from asyncua.crypto.cert_gen import (
        dump_private_key_as_pem,
        generate_private_key,
        generate_self_signed_app_certificate,
    )
    from cryptography import x509
    from cryptography.hazmat.primitives.serialization import Encoding
    from cryptography.hazmat.primitives.x509.oid import ExtendedKeyUsageOID
except ImportError:
    try:
        from asyncua.crypto.cert_gen import (
            dump_private_key_as_pem,
            generate_private_key,
            generate_self_signed_app_certificate,
        )
        from cryptography import x509
        from cryptography.hazmat.primitives.serialization import Encoding
        from cryptography.x509.oid import ExtendedKeyUsageOID
    except ImportError:
        print("[ERROR] asyncua not installed.  Run:  pip install asyncua")
        sys.exit(1)


async def generate(
    app_uri: str,
    app_name: str,
    org: str,
    country: str,
    out_dir: Path,
    valid_days: int = 3650,
) -> tuple[Path, Path]:
    """
    Generate client certificate and key.
    Returns (cert_path, key_path).
    """
    out_dir.mkdir(parents=True, exist_ok=True)

    # asyncua convention: key=PEM, cert=DER
    key_path = out_dir / "client.pem"  # private key  → PEM
    cert_path = out_dir / "client.der"  # certificate  → DER

    hostname = socket.getfqdn()

    subject_attrs = {
        "commonName": app_name,
        "organizationName": org,
        "countryName": country,
    }

    subject_alt_names: list[x509.GeneralName] = [
        x509.UniformResourceIdentifier(app_uri),
        x509.DNSName(hostname),
    ]

    # Generate RSA private key and write as PEM
    private_key = generate_private_key()
    key_path.write_bytes(dump_private_key_as_pem(private_key))

    # Generate certificate with the requested validity duration
    cert = generate_self_signed_app_certificate(
        private_key=private_key,
        common_name=app_name,
        names=subject_attrs,
        subject_alt_names=subject_alt_names,
        extended=[ExtendedKeyUsageOID.CLIENT_AUTH],
        days=valid_days,
    )
    cert_path.write_bytes(cert.public_bytes(encoding=Encoding.DER))

    return cert_path, key_path


def print_cert_info(cert_path: Path) -> None:
    try:
        from cryptography.x509 import load_der_x509_certificate

        cert = load_der_x509_certificate(cert_path.read_bytes())
        print(f"\n  Certificate details ({cert_path.name}):")
        print(f"    Subject   : {cert.subject.rfc4514_string()}")
        print(f"    Valid from: {cert.not_valid_before_utc.strftime('%Y-%m-%d')}")
        print(f"    Valid to  : {cert.not_valid_after_utc.strftime('%Y-%m-%d')}")
        print(f"    Serial    : {cert.serial_number:X}")
        try:
            from cryptography.x509 import SubjectAlternativeName

            san = cert.extensions.get_extension_for_class(SubjectAlternativeName)
            print(f"    SAN       : {', '.join(str(v) for v in san.value)}")
        except Exception:
            pass
    except Exception as e:
        print(f"  (could not parse cert details: {e})")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Generate OPC-UA client certificate using asyncua's built-in generator.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    p.add_argument(
        "--app-uri",
        "-u",
        default="urn:IoTGateway:client",
        metavar="URI",
        help="ApplicationUri embedded in the cert SAN (default: urn:IoTGateway:client)",
    )
    p.add_argument(
        "--app-name",
        "-n",
        default="IoT Gateway",
        metavar="NAME",
        help="Common name (CN) in the certificate subject",
    )
    p.add_argument(
        "--org",
        "-o",
        default="My Organisation",
        metavar="ORG",
        help="Organisation name",
    )
    p.add_argument(
        "--country",
        "-c",
        default="DE",
        metavar="CC",
        help="Two-letter country code (default: DE)",
    )
    p.add_argument(
        "--out-dir",
        "-d",
        default="certs",
        metavar="DIR",
        help="Output directory (default: ./certs)",
    )
    p.add_argument(
        "--valid-days",
        "-v",
        type=int,
        default=36500,
        metavar="DAYS",
        help="Certificate validity in days (default: 36500 = ~100 years)",
    )
    return p.parse_args()


def main() -> None:
    args = parse_args()
    out_dir = Path(args.out_dir)

    print("=" * 60)
    print(" OPC-UA Certificate Generator  (asyncua native format)")
    print("=" * 60)
    print(f"\n  App URI  : {args.app_uri}")
    print(f"  App Name : {args.app_name}")
    print(f"  Org      : {args.org}")
    print(f"  Country  : {args.country}")
    print(f"  Out dir  : {out_dir.resolve()}")
    print(f"  Valid    : {args.valid_days} days (~{args.valid_days // 365} years)")
    print(f"\n  Generating certificate and key ...")

    cert_path, key_path = asyncio.run(
        generate(
            app_uri=args.app_uri,
            app_name=args.app_name,
            org=args.org,
            country=args.country,
            out_dir=out_dir,
            valid_days=args.valid_days,
        )
    )

    print(f"\n  ✓  client.der  →  {cert_path}  (certificate, DER)")
    print(f"  ✓  client.pem  →  {key_path}  (private key,  PEM)")
    print_cert_info(cert_path)

    print(f"""
{"=" * 60}
 Done — next steps
{"=" * 60}

1. Import client.der into Kepware's trusted-client store:
     Kepware OPC UA Configuration Manager
       → Trusted Clients → Import → select client.der

2. Update config.json:

   "security": {{
     "mode": "cert",
     "policy": "Basic256Sha256",
     "security_mode": "SignAndEncrypt",
     "client_cert": "{cert_path.resolve()}",
     "client_key":  "{key_path.resolve()}"
   }}

Note: server_cert is NOT needed — the gateway auto-fetches
it from Kepware during the security handshake.
""")


if __name__ == "__main__":
    main()

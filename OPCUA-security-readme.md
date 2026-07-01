# OPC-UA Security Configuration Guide

This document describes all available security modes for the OPC-UA client
in `config.json`, including when to use each mode, required setup steps, and
ready-to-paste configuration examples.

---

## Overview

Security is configured in the `opcua.security` block of `config.json`.
The active mode is controlled by the `"mode"` field. All other fields are
only required for the mode currently in use.

```
opcua.security.mode  →  none | username | cert | username_cert
```

### Certificate file format rules

When using certificate-based modes, asyncua determines the file format **by
extension**. Using the wrong extension causes a silent parse error. Always
use the filenames produced by `generate_opcua_certs.py` without renaming:

| File | Format | Config field |
|---|---|---|
| `client.der` | DER binary — certificate | `client_cert` |
| `client.pem` | PEM text — private key | `client_key` |

---

## Mode 1 — `none` (No Security)

**No authentication, no encryption.** The connection is completely open.

Use only on air-gapped, isolated test networks where there is zero risk of
unauthorised access.

```json
"security": {
  "mode": "none"
}
```

---

## Mode 2 — `username` (Username + Password)

**Username and password authentication. No encryption.**

The simplest mode to configure — no certificates are needed. Credentials are
transmitted in plaintext over the OPC-UA binary protocol, so this is suitable
for internal/trusted networks but not for connections crossing the open
internet or untrusted segments.

```json
"security": {
  "mode": "username",
  "username": "OPCUAClient",
  "password": "MyPassword123"
}
```

**Kepware setup:** Create a user account under:
`Kepware OPC UA Configuration Manager → User Manager → Add User`

---

## Mode 3 — `cert` (Certificate — Sign only)

**Signed messages, no channel encryption.**

Every message is cryptographically signed using the client certificate, so
the server can detect tampering. The message payload is not encrypted.
Use this when the server requires signing but the network already provides
transport-layer encryption (e.g. a VPN tunnel).

```json
"security": {
  "mode": "cert",
  "policy": "Basic256Sha256",
  "security_mode": "Sign",
  "client_cert": "/opt/client/certs/client.der",
  "client_key":  "/opt/client/certs/client.pem"
}
```

---

## Mode 4 — `cert` (Certificate — Sign + Encrypt) ✅ Recommended for production

**Signed and encrypted channel using RSA certificates.**

This is the recommended mode for Kepware in a production environment. Every
message is both signed (integrity) and encrypted (confidentiality). No
username or password is needed — the certificate itself proves identity.

### Available policies

| Policy | Algorithm | Recommendation |
|---|---|---|
| `Basic256Sha256` | RSA-2048, SHA-256 | ✅ Recommended — widely supported |
| `Aes128_Sha256_RsaOaep` | AES-128, SHA-256 | Modern alternative |
| `Aes256_Sha256_RsaPss` | AES-256, SHA-256 | Strongest — requires Kepware v6.14+ |
| `Basic256` | RSA-2048, SHA-1 | ⚠ Deprecated — avoid if possible |
| `Basic128Rsa15` | RSA-1024, SHA-1 | ⚠ Deprecated — avoid if possible |

```json
"security": {
  "mode": "cert",
  "policy": "Basic256Sha256",
  "security_mode": "SignAndEncrypt",
  "client_cert": "/opt/client/certs/client.der",
  "client_key":  "/opt/client/certs/client.pem"
}
```

> **Note on `server_cert`:** Do not add a `server_cert` field. The gateway
> automatically fetches the Kepware server certificate during the security
> handshake via an anonymous discovery connection. This avoids a known Kepware
> bug where the server certificate has a non-positive serial number (an
> RFC 5280 violation) which newer versions of the `cryptography` library
> reject when loading from a PEM file.

### Kepware setup steps

1. **Generate client certificates** on the gateway device:
   ```bash
   python3 generate_opcua_certs.py \
     --app-uri  "urn:IoTGateway:client" \
     --app-name "OPCUA TWX Gateway" \
     --org      "My Company" \
     --country  DE \
     --out-dir  ./certs
   ```
   This creates `certs/client.der` (certificate) and `certs/client.pem` (key).

2. **Copy `client.der`** to the Windows machine running Kepware.

3. **Import into Kepware's trust store:**
   ```
   Kepware OPC UA Configuration Manager (system tray icon, right-click)
     → Trusted Clients tab
     → Import → select client.der
   ```

4. **Restart the Kepware Windows service.**

5. **Update `config.json`** with the paths above, then restart the gateway app.

---

## Mode 5 — `username_cert` (Certificate Channel + Username Identity)

**Maximum security: encrypted channel via certificate, user identity via
username + password.**

The secure channel is established and encrypted using the RSA certificate
(same as Mode 4). On top of that, the session is authenticated with a
username and password. This provides both transport security and user-level
access control — ideal for environments where Kepware has per-user
permissions configured.

```json
"security": {
  "mode": "username_cert",
  "username": "OPCUAClient",
  "password": "MyPassword123",
  "policy": "Basic256Sha256",
  "security_mode": "SignAndEncrypt",
  "client_cert": "/opt/client/certs/client.der",
  "client_key":  "/opt/client/certs/client.pem"
}
```

Kepware setup is the same as Mode 4 (import `client.der` into trusted
clients) plus creating a matching user account in the Kepware User Manager.

---

## Quick reference

| Mode | Encrypted | Auth method | Certs needed | Complexity |
|---|---|---|---|---|
| `none` | ✗ | None | No | Trivial |
| `username` | ✗ | User + Password | No | Low |
| `cert` + `Sign` | ✗ | Certificate | Yes | Medium |
| `cert` + `SignAndEncrypt` | ✓ | Certificate | Yes | Medium |
| `username_cert` | ✓ | Certificate + User + Password | Yes | High |

---

## Certificate generation reference

```bash
# Generate client certificate and private key
python3 generate_opcua_certs.py \
  --app-uri  "urn:IoTGateway:client"   \  # Must match client.application_uri
  --app-name "OPCUA TWX Gateway"       \  # Human-readable CN in the cert
  --org      "My Company GmbH"         \  # Organisation field
  --country  DE                        \  # ISO 3166 two-letter code
  --out-dir  ./certs                      # Output directory

# Output:
#   certs/client.der  →  client_cert in config.json
#   certs/client.pem  →  client_key  in config.json
```

The `--app-uri` value is embedded in the certificate's Subject Alternative
Name (SAN) and must match `client.application_uri` in asyncua. If they
differ, Kepware rejects the connection with `BadSecurityChecksFailed`. The
gateway reads the URI from the certificate automatically, so no additional
config is needed.

---

## Troubleshooting

| Error | Likely cause | Fix |
|---|---|---|
| `BadSecurityChecksFailed` | `client.der` not in Kepware trust store | Import `client.der` → restart Kepware |
| `BadSecurityChecksFailed` | ApplicationUri mismatch | Ensure `--app-uri` matches what was imported into Kepware |
| `Could not deserialize key data` | Wrong file format for extension | Use `client.der` (DER cert) and `client.pem` (PEM key) — do not rename |
| `coroutine was never awaited` | `set_security` called without `await` | Upgrade `connection.py` to the latest version |
| `CryptographyDeprecationWarning: serial number` | Kepware cert has invalid serial | Normal warning — server_cert is auto-fetched as DER, bypassing the issue |
| `Valid PEM but no BEGIN/END delimiters` | Old DER key file left over from a previous attempt | Delete `certs/client.pem` and `certs/client.der` and regenerate |

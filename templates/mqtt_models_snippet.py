"""
Snippet to add to config/models.py
════════════════════════════════════════════════════════════════════════════════
Paste this block into config/models.py, after the ModbusConfig class.
"""

from dataclasses import dataclass, field   # already imported in models.py


@dataclass
class MQTTConfig:
    """
    MQTT subscriber settings (aiomqtt / paho-mqtt v2).

    Connection
    ──────────
    host / port         Broker address.  Default MQTT port is 1883 (plain)
                        or 8883 (TLS).
    client_id           Empty string = auto-generate a unique ID.
    keepalive_seconds   How often the client sends PINGREQ to the broker.
    timeout_seconds     Socket connect / read timeout.
    qos                 MQTT Quality of Service: 0 (at-most-once),
                        1 (at-least-once), 2 (exactly-once).

    Authentication
    ──────────────
    username / password Leave empty for anonymous brokers.
    tls_enabled         Enable TLS.  Port usually changes to 8883.
    ca_cert             Path to broker CA cert (empty = no server validation).
    client_cert / key   Paths for mutual TLS (mTLS).

    Reconnect
    ─────────
    initial_reconnect_delay     First retry delay in seconds.
    max_reconnect_delay         Cap for exponential back-off.
    reconnect_backoff_multiplier Multiply delay by this factor each attempt.
    """
    enabled:                      bool  = False
    host:                         str   = "localhost"
    port:                         int   = 1883
    client_id:                    str   = ""
    keepalive_seconds:            int   = 60
    timeout_seconds:              float = 10.0
    qos:                          int   = 1
    tags_file:                    str   = "mqtt_tags.json"
    username:                     str   = ""
    password:                     str   = ""
    tls_enabled:                  bool  = False
    ca_cert:                      str   = ""
    client_cert:                  str   = ""
    client_key:                   str   = ""
    initial_reconnect_delay:      float = 5.0
    max_reconnect_delay:          float = 120.0
    reconnect_backoff_multiplier: float = 2.0
    log_values_to_console:        bool  = False

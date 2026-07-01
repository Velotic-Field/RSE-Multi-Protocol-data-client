"""
core/value_expander.py
Expand a raw OPC-UA value (scalar, array, struct, enum) into a flat list of
(name, value) pairs before sink dispatch.

Design principle: "Flatten at the boundary"
───────────────────────────────────────────
All complex OPC-UA values are reduced to scalar (name, value) pairs HERE,
before reaching deadband filtering, aggregation, or any writer.  This keeps
the entire downstream pipeline unchanged.

Fast path (array_mode="scalar", no enum_map, no struct_fields):
    expand_value() returns [(cfg.name, raw_value)] with just two boolean
    checks — negligible overhead for standard scalar nodes.

Thrift type compatibility
─────────────────────────
The Axeda/ThingWorx Thrift writer (_make_data_item) recognises three types:
    bool       → TDataType.Digital
    float()    → TDataType.Analog   (any numeric that float() can convert)
    otherwise  → TDataType.String

After expansion by this module every (name, value) pair is a scalar:
    • Enum labels              → String
    • JSON-serialised arrays   → String
    • Hex-encoded raw structs  → String
    • Array elements / struct fields → their native Python type
      (bool → Digital, int/float → Analog, str → String)

No Thrift writer changes are required.

Deadband note
─────────────
deadband_filter.should_pass() is called on the RAW value before expand_value().
For list/tuple values float(value) raises TypeError, which DeadbandFilter
catches and treats as "pass" (True).  Arrays therefore always bypass deadband
in v1 — configure per-element deadband via separate NodeConfig entries if needed.
"""

from __future__ import annotations

import json
import logging
from dataclasses import fields as dc_fields, is_dataclass
from typing import Any, List, Tuple

from config.models import NodeConfig

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def expand_value(cfg: NodeConfig, raw_value: Any) -> List[Tuple[str, Any]]:
    """Convert one raw node value into one or more ``(name, value)`` pairs.

    Returns a list with at least one element.  For scalar nodes the list
    always has exactly one element — ``[(cfg.name, raw_value)]``.

    Processing order:
        1. Enum map       — always produces a single scalar, returned immediately
        2. Scalar fast path — no expansion needed
        3. Array          — list / tuple dispatch
        4. Struct         — asyncua decoded dataclass or ExtensionObject
        5. Fallback       — scalar pass-through
    """

    # 1. Enum mapping (only for scalar integer/float values)
    if cfg.enum_map and not isinstance(raw_value, (list, tuple)):
        return [(cfg.name, _apply_enum(raw_value, cfg.enum_map))]

    # 2. Scalar fast path (covers 100% of standard existing nodes)
    # Two guards keep this fast path honest:
    #   a) list/tuple → fall through to _expand_array() (auto-JSON + warning for "scalar" mode)
    #   b) decoded asyncua struct (@dataclass) → fall through to _expand_struct()
    #      so fields are auto-discovered even when struct_fields=() (the default)
    if cfg.array_mode == "scalar" and not cfg.struct_fields:
        if not isinstance(raw_value, (list, tuple)) and not _is_decoded_struct(raw_value):
            return [(cfg.name, raw_value)]

    # 3. Array
    if isinstance(raw_value, (list, tuple)):
        return _expand_array(cfg, raw_value)

    # 4. Struct / ExtensionObject
    if cfg.struct_fields or _is_decoded_struct(raw_value):
        return _expand_struct(cfg, raw_value)

    # 5. Fallback (scalar with no special config)
    return [(cfg.name, raw_value)]


# ---------------------------------------------------------------------------
# Enum
# ---------------------------------------------------------------------------

def _apply_enum(value: Any, enum_map: tuple) -> Any:
    """Map a value to its string label using the frozen enum_map tuple.

    enum_map is a sorted tuple of (key_str, label_str) pairs, e.g.
        (("0","Stopped"),("1","Running"),("2","Fault"))

    Unmapped values are returned unchanged (numeric or string).
    """
    try:
        key = str(int(value)) if isinstance(value, (int, float)) else str(value)
    except (TypeError, ValueError):
        key = str(value)

    for k, v in enum_map:
        if k == key:
            return v
    return value   # unmapped: pass through as-is


# ---------------------------------------------------------------------------
# Array
# ---------------------------------------------------------------------------

def _expand_array(cfg: NodeConfig, arr: Any) -> List[Tuple[str, Any]]:
    """Expand an array value according to cfg.array_mode.

    Modes:
        json    → one (name, JSON-string) pair
        first   → one (name, arr[0]) pair
        flatten → N pairs; cfg.array_names supplies custom names if provided
        scalar  → (array_mode default) logs a warning, falls back to json
    """
    items = list(arr)

    if cfg.array_mode == "json":
        return [(cfg.name, json.dumps(items))]

    if cfg.array_mode == "first":
        if items:
            return [(cfg.name, items[0])]
        logger.warning(
            f"[EXPAND] array_mode='first' on empty array for node '{cfg.name}' — "
            "storing None"
        )
        return [(cfg.name, None)]

    if cfg.array_mode == "flatten":
        names = cfg.array_names   # tuple, may be empty
        result: List[Tuple[str, Any]] = []
        for i, v in enumerate(items):
            elem_name = names[i] if (names and i < len(names)) else f"{cfg.name}[{i}]"
            result.append((elem_name, v))
        return result

    # array_mode="scalar" but the server delivered a list — auto-JSON + warning
    logger.warning(
        f"[EXPAND] Node '{cfg.name}' returned a list but array_mode='scalar'. "
        "Storing as JSON string. "
        "Set array_mode='flatten' or 'json' in opc_nodes.json to suppress this warning."
    )
    return [(cfg.name, json.dumps(items))]


# ---------------------------------------------------------------------------
# Struct / ExtensionObject
# ---------------------------------------------------------------------------

def _is_decoded_struct(value: Any) -> bool:
    """True if asyncua successfully decoded the struct into a Python @dataclass."""
    return is_dataclass(value) and not isinstance(value, type)


def _expand_struct(cfg: NodeConfig, struct: Any) -> List[Tuple[str, Any]]:
    """Extract fields from a decoded OPC-UA struct or raw ExtensionObject.

    asyncua decodes known struct types into Python @dataclasses automatically
    when the server provides type information.  Unknown types remain as
    ExtensionObject with a raw bytes Body — stored as hex with a warning.

    Field naming: "ParentName.FieldName"
    (consistent with multi-server qualified naming: "server_id.NodeName")
    """
    # --- Undecoded ExtensionObject (asyncua could not find type info) ---
    try:
        from asyncua.ua import ExtensionObject  # local import to avoid hard dep
        if isinstance(struct, ExtensionObject):
            body = struct.Body or b""
            logger.warning(
                f"[EXPAND] Node '{cfg.name}': received undecoded ExtensionObject "
                "(server did not provide type info). Storing Body as hex string. "
                "To enable automatic decoding, call client.load_type_definitions() "
                "before the connection loop starts."
            )
            return [(cfg.name, body.hex())]
    except ImportError:
        pass

    # --- Not a dataclass and not an ExtensionObject — unexpected type ---
    if not _is_decoded_struct(struct):
        logger.warning(
            f"[EXPAND] Node '{cfg.name}': unexpected value type "
            f"{type(struct).__name__!r} for struct expansion. Falling back to str()."
        )
        return [(cfg.name, str(struct))]

    # --- Decoded asyncua @dataclass ---
    if cfg.struct_fields:
        # Explicit field list from opc_nodes.json
        field_names = list(cfg.struct_fields)
    else:
        # Auto-discover: skip fields with repr=False (asyncua internal markers
        # like "Encoding" and "SwitchField") and private names.
        field_names = [
            f.name
            for f in dc_fields(struct)
            if f.repr and not f.name.startswith("_")
        ]

    result: List[Tuple[str, Any]] = []
    for fname in field_names:
        try:
            fval = getattr(struct, fname)
        except AttributeError:
            available = [f.name for f in dc_fields(struct)]
            logger.warning(
                f"[EXPAND] Node '{cfg.name}': struct has no field '{fname}'. "
                f"Available fields: {available}"
            )
            continue
        result.append((f"{cfg.name}.{fname}", fval))

    if not result:
        logger.warning(
            f"[EXPAND] Node '{cfg.name}': no fields extracted from struct "
            f"{type(struct).__name__!r}. Falling back to str()."
        )
        return [(cfg.name, str(struct))]

    return result

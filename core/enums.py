"""
core/enums.py
All enumerations used across the project.
"""

from enum import Enum


class ConnectionState(Enum):
    """OPC-UA connection state."""
    DISCONNECTED = "disconnected"
    CONNECTING = "connecting"
    CONNECTED = "connected"
    RECONNECTING = "reconnecting"
    SHUTTING_DOWN = "shutting_down"


class NodeMode(Enum):
    """Data acquisition mode for a node."""
    SUBSCRIPTION = "subscription"   # Push on value change
    POLLING = "polling"             # Cyclic read


class DeadbandType(Enum):
    """Deadband filter type."""
    NONE = "none"
    ABSOLUTE = "absolute"
    PERCENT = "percent"


class AggregationType(Enum):
    """Aggregation function type."""
    NONE = "none"
    AVERAGE = "average"
    MIN = "min"
    MAX = "max"
    SUM = "sum"
    COUNT = "count"
    FIRST = "first"
    LAST = "last"


class AggregationInterval(Enum):
    """Predefined aggregation intervals."""
    MINUTE = "minute"
    HOUR = "hour"
    DAY = "day"
    CUSTOM = "custom_seconds"


class SiemensArea(Enum):
    """S7 memory area identifiers (maps to snap7 Area enum values)."""
    DB = "DB"   # Data Block
    M  = "M"    # Bit Memory (Merker)
    I  = "I"    # Process Input Image
    Q  = "Q"    # Process Output Image


class SiemensDataType(Enum):
    """
    Supported S7 data types with their on-wire byte sizes.

    Use the .byte_size property to get how many bytes to read for a tag.
    BOOL still reads one full byte; the caller extracts the individual bit.
    """
    BOOL  = "BOOL"   # 1 bit  → read 1 byte
    BYTE  = "BYTE"   # 1 byte unsigned
    INT   = "INT"    # 2 bytes signed (S7 INT = 16-bit)
    UINT  = "UINT"   # 2 bytes unsigned
    WORD  = "WORD"   # 2 bytes raw
    DINT  = "DINT"   # 4 bytes signed
    DWORD = "DWORD"  # 4 bytes raw
    REAL  = "REAL"   # 4 bytes IEEE 754 float
    LREAL = "LREAL"  # 8 bytes IEEE 754 double

    @property
    def byte_size(self) -> int:
        return {
            "BOOL": 1, "BYTE": 1,
            "INT": 2,  "UINT": 2, "WORD": 2,
            "DINT": 4, "DWORD": 4, "REAL": 4,
            "LREAL": 8,
        }[self.value]

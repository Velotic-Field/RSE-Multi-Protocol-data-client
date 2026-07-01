"""
core/deadband.py
Deadband filter – passes values only when change exceeds configured threshold.
"""

from __future__ import annotations

import logging
from typing import Any, Dict, List

from config.models import NodeConfig, DeadbandConfig
from core.enums import DeadbandType


class DeadbandFilter:
    """
    Filters values based on deadband configuration.
    Only passes values that exceed the deadband threshold.
    """

    def __init__(self, nodes: List[NodeConfig], logger: logging.Logger):
        self.logger = logger.getChild("deadband")
        self._last_values: Dict[str, float] = {}
        self._configs: Dict[str, DeadbandConfig] = {
            n.node_id: n.deadband for n in nodes
        }
        self._filtered_count = 0
        self._passed_count = 0

    def should_pass(self, node_id: str, value: Any) -> bool:
        """
        Check if value should pass the deadband filter.
        Returns True if value should be stored/processed.
        """
        config = self._configs.get(node_id)

        if not config or config.type == DeadbandType.NONE:
            self._passed_count += 1
            return True

        try:
            current = float(value)
        except (TypeError, ValueError):
            self._passed_count += 1
            return True

        if node_id not in self._last_values:
            self._last_values[node_id] = current
            self._passed_count += 1
            return True

        last = self._last_values[node_id]
        diff = abs(current - last)

        if config.type == DeadbandType.ABSOLUTE:
            threshold = config.value
        else:  # PERCENT
            threshold = abs(last) * (config.value / 100.0) if last != 0 else config.value

        if diff >= threshold:
            self._last_values[node_id] = current
            self._passed_count += 1
            return True
        else:
            self._filtered_count += 1
            return False

    def get_stats(self) -> Dict[str, Any]:
        """Get filter statistics."""
        total = self._passed_count + self._filtered_count
        return {
            "passed": self._passed_count,
            "filtered": self._filtered_count,
            "total": total,
            "filter_ratio": round(self._filtered_count / total * 100, 1) if total > 0 else 0,
        }

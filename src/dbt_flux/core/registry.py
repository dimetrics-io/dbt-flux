"""Adapter discovery via Python entry points.

The two groups ``dbt_flux.sources`` and ``dbt_flux.targets`` map type names
(e.g. ``mssql``, ``csv``) to adapter classes. Built-in adapters are
registered in :file:`pyproject.toml`; third-party plugins simply add their
own entry points and become available without any core changes.
"""
from __future__ import annotations

from importlib.metadata import entry_points
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from dbt_flux.core.base import InstanceConfig, SourceAdapter, TargetAdapter

SOURCE_GROUP = "dbt_flux.sources"
TARGET_GROUP = "dbt_flux.targets"


class AdapterNotFoundError(LookupError):
    """Raised when no adapter is registered for a given type name."""


def _load_class(group: str, type_name: str) -> type:
    eps = entry_points(group=group)
    matching = [ep for ep in eps if ep.name == type_name]
    if not matching:
        available = sorted({ep.name for ep in eps})
        raise AdapterNotFoundError(
            f"No adapter registered as '{type_name}' in group '{group}'. "
            f"Available: {available}"
        )
    return matching[0].load()


def get_source(config: InstanceConfig) -> SourceAdapter:
    cls = _load_class(SOURCE_GROUP, config.type)
    return cls(config)


def get_target(config: InstanceConfig) -> TargetAdapter:
    cls = _load_class(TARGET_GROUP, config.type)
    return cls(config)


def list_sources() -> list[str]:
    return sorted({ep.name for ep in entry_points(group=SOURCE_GROUP)})


def list_targets() -> list[str]:
    return sorted({ep.name for ep in entry_points(group=TARGET_GROUP)})

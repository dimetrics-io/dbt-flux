"""Parser for the ``external_instances`` section in dbt's ``profiles.yml``.

We piggy-back on dbt's existing credential management (env_var, secrets
backends) by reading the same file dbt does. The section sits at the
profile level, parallel to ``outputs``::

    my_profile:
      target: dev
      outputs:
        dev: { ... }
      external_instances:
        sqlbi01_datahub:
          type: mssql
          server: sqlbi01
          database: DATAHUB
          authentication: windows
"""
from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any

import yaml

from dbt_flux.core.base import InstanceConfig

# Match dbt's env_var pattern so users can write `{{ env_var('FOO') }}` /
# `${FOO}` style placeholders. We keep it simple: ${VAR} only.
_ENV_PATTERN = re.compile(r"\$\{([A-Z_][A-Z0-9_]*)\}")


class ProfileError(RuntimeError):
    """Raised on malformed or missing profile data."""


def _expand_env(value: Any) -> Any:
    if isinstance(value, str):
        return _ENV_PATTERN.sub(lambda m: os.environ.get(m.group(1), m.group(0)), value)
    if isinstance(value, dict):
        return {k: _expand_env(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_expand_env(v) for v in value]
    return value


def default_profiles_path() -> Path:
    env = os.environ.get("DBT_PROFILES_DIR")
    base = Path(env).expanduser() if env else Path.home() / ".dbt"
    return base / "profiles.yml"


def load_external_instances(
    profile_name: str,
    profiles_path: Path | None = None,
) -> dict[str, InstanceConfig]:
    """Load all ``external_instances`` entries from a given profile.

    Returns a mapping of instance name → :class:`InstanceConfig`.
    """
    path = profiles_path or default_profiles_path()
    if not path.is_file():
        raise ProfileError(f"profiles.yml not found at {path}")

    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    profile = raw.get(profile_name)
    if profile is None:
        raise ProfileError(f"Profile '{profile_name}' not found in {path}")

    instances_raw = profile.get("external_instances") or {}
    if not isinstance(instances_raw, dict):
        raise ProfileError(
            f"'external_instances' in profile '{profile_name}' must be a mapping"
        )

    result: dict[str, InstanceConfig] = {}
    for name, cfg in instances_raw.items():
        if not isinstance(cfg, dict):
            raise ProfileError(f"Instance '{name}' must be a mapping, got {type(cfg).__name__}")
        adapter_type = cfg.get("type")
        if not adapter_type:
            raise ProfileError(f"Instance '{name}' is missing 'type'")
        # Support both flat format (type + keys at same level) and
        # nested format (type + options: {...}).
        if "options" in cfg and isinstance(cfg["options"], dict):
            options = cfg["options"]
        else:
            options = {k: v for k, v in cfg.items() if k != "type"}
        result[name] = InstanceConfig(
            name=name,
            type=str(adapter_type),
            options=_expand_env(options),
        )
    return result


def get_instance(
    profile_name: str,
    instance_name: str,
    profiles_path: Path | None = None,
) -> InstanceConfig:
    instances = load_external_instances(profile_name, profiles_path)
    if instance_name not in instances:
        available = sorted(instances)
        raise ProfileError(
            f"External instance '{instance_name}' not found in profile "
            f"'{profile_name}'. Available: {available}"
        )
    return instances[instance_name]

from dbt_flux.core.registry import (
    AdapterNotFoundError,
    get_source,
    get_target,
    list_sources,
    list_targets,
)
from dbt_flux.core.base import InstanceConfig
import pytest


def test_dummy_adapter_is_registered() -> None:
    assert "dummy" in list_sources()
    assert "dummy" in list_targets()


def test_get_source_returns_correct_class() -> None:
    cfg = InstanceConfig(name="x", type="dummy", options={})
    src = get_source(cfg)
    assert src.type_name == "dummy"


def test_get_target_returns_correct_class() -> None:
    cfg = InstanceConfig(name="x", type="dummy", options={})
    tgt = get_target(cfg)
    assert tgt.type_name == "dummy"


def test_unknown_adapter_raises() -> None:
    cfg = InstanceConfig(name="x", type="does_not_exist_xyz", options={})
    with pytest.raises(AdapterNotFoundError):
        get_source(cfg)

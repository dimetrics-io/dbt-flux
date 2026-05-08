from pathlib import Path

import pytest

from dbt_flux.core.profile import (
    ProfileError,
    get_instance,
    load_external_instances,
)


def write_profile(tmp_path: Path, content: str) -> Path:
    path = tmp_path / "profiles.yml"
    path.write_text(content, encoding="utf-8")
    return path


def test_loads_external_instances(tmp_path: Path) -> None:
    profile_path = write_profile(
        tmp_path,
        """
my_proj:
  target: dev
  outputs:
    dev:
      type: sqlserver
      server: localhost
      database: dev
  external_instances:
    datahub:
      type: mssql
      server: sqlbi01
      database: DATAHUB
      authentication: windows
    customer_csv:
      type: csv
      path: /tmp/customers.csv
""",
    )

    instances = load_external_instances("my_proj", profile_path)
    assert set(instances) == {"datahub", "customer_csv"}
    assert instances["datahub"].type == "mssql"
    assert instances["datahub"].options["server"] == "sqlbi01"
    assert instances["customer_csv"].type == "csv"


def test_env_var_expansion(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DH_SERVER", "prod-sql.example.com")
    profile_path = write_profile(
        tmp_path,
        """
my_proj:
  external_instances:
    datahub:
      type: mssql
      server: ${DH_SERVER}
      database: DATAHUB
""",
    )
    cfg = get_instance("my_proj", "datahub", profile_path)
    assert cfg.options["server"] == "prod-sql.example.com"


def test_missing_profile_raises(tmp_path: Path) -> None:
    profile_path = write_profile(tmp_path, "other_proj:\n  outputs: {}\n")
    with pytest.raises(ProfileError):
        load_external_instances("my_proj", profile_path)


def test_missing_instance_raises(tmp_path: Path) -> None:
    profile_path = write_profile(
        tmp_path,
        """
my_proj:
  external_instances:
    datahub:
      type: mssql
      server: x
      database: y
""",
    )
    with pytest.raises(ProfileError):
        get_instance("my_proj", "nonexistent", profile_path)


def test_instance_without_type_raises(tmp_path: Path) -> None:
    profile_path = write_profile(
        tmp_path,
        """
my_proj:
  external_instances:
    bad:
      server: x
""",
    )
    with pytest.raises(ProfileError):
        load_external_instances("my_proj", profile_path)

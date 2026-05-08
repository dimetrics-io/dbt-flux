from pathlib import Path

import pyarrow as pa

from dbt_flux.adapters.csv.source import CsvSource
from dbt_flux.core.base import InstanceConfig, ReadOptions


def test_csv_source_reads_simple_file(tmp_path: Path) -> None:
    csv_path = tmp_path / "customers.csv"
    csv_path.write_text(
        "id,name,active\n1,alice,true\n2,bob,false\n3,carol,true\n",
        encoding="utf-8",
    )
    src = CsvSource(
        InstanceConfig(name="c", type="csv", options={"path": str(csv_path)})
    )
    reader = src.read_arrow(ReadOptions(batch_size=2))
    table = pa.Table.from_batches(list(reader))
    assert table.num_rows == 3
    assert table.column_names == ["id", "name", "active"]
    assert table.column("name").to_pylist() == ["alice", "bob", "carol"]


def test_csv_source_supports_custom_delimiter(tmp_path: Path) -> None:
    csv_path = tmp_path / "data.csv"
    csv_path.write_text("a;b;c\n1;2;3\n4;5;6\n", encoding="utf-8")
    src = CsvSource(
        InstanceConfig(
            name="c",
            type="csv",
            options={"path": str(csv_path), "delimiter": ";"},
        )
    )
    table = pa.Table.from_batches(list(src.read_arrow(ReadOptions())))
    assert table.num_rows == 2
    assert table.column_names == ["a", "b", "c"]

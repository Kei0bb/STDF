"""Tests for the single-source DuckDB view module (stdf_platform.mounts)."""

import re

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from pathlib import Path

from stdf_platform.mounts import setup_views


def _write_parts(data_dir: Path):
    path = (
        data_dir / "parts" / "product=PROD" / "test_category=CP"
        / "sub_process=" / "lot_id=LOT1" / "wafer_id=W1" / "retest=0" / "data.parquet"
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    schema = pa.schema([
        ("part_id", pa.string()),
        ("lot_id", pa.string()), ("wafer_id", pa.string()), ("part_txt", pa.string()),
        ("x_coord", pa.int64()), ("y_coord", pa.int64()),
        ("soft_bin", pa.int64()), ("passed", pa.bool_()), ("retest_num", pa.int64()),
        ("retest_flag", pa.int64()),
    ])
    table = pa.table({
        "part_id": ["P0", "P1"],
        "lot_id": ["LOT1", "LOT1"], "wafer_id": ["W1", "W1"], "part_txt": ["", ""],
        "x_coord": [1, 2], "y_coord": [1, 2], "soft_bin": [1, 0],
        "passed": [True, False], "retest_num": [0, 0], "retest_flag": [0, 0],
    }, schema=schema)
    pq.write_table(table, path)


def _write_parts_parquet(path: Path, rows: list[dict]):
    path.parent.mkdir(parents=True, exist_ok=True)
    schema = pa.schema([
        ("part_id", pa.string()), ("part_txt", pa.string()),
        ("lot_id", pa.string()), ("wafer_id", pa.string()),
        ("head_num", pa.int64()), ("site_num", pa.int64()),
        ("x_coord", pa.int64()), ("y_coord", pa.int64()),
        ("hard_bin", pa.int64()), ("soft_bin", pa.int64()),
        ("passed", pa.bool_()), ("test_count", pa.int64()), ("test_time", pa.int64()),
        ("retest_num", pa.int64()), ("retest_flag", pa.int64()),
    ])
    table = pa.table({k: [r[k] for r in rows] for k in schema.names}, schema=schema)
    pq.write_table(table, path)


def _setup_conn(data_dir: Path) -> duckdb.DuckDBPyConnection:
    """本番と同じ setup_views を使う。

    以前は parts_final の SQL をテスト内にコピーしていたため、本体の定義
    (FT の part_txt キー等)が変わってもテストが古い定義のまま通っていた。
    """
    conn = duckdb.connect(":memory:")
    setup_views(conn, data_dir)
    return conn


def test_setup_views_raises_on_empty_dir_naming_the_resolved_path(tmp_path):
    """Was: an empty data_dir returned []. That silence is exactly how a
    mistyped/cwd-relative data_dir went unnoticed until a later Catalog
    Error, so it now raises — naming the path it actually resolved."""
    import pytest
    conn = duckdb.connect(":memory:")
    with pytest.raises(RuntimeError, match=re.escape(str(tmp_path.resolve()))):
        setup_views(conn, tmp_path)


def test_parts_final_excludes_null_retest_flag(tmp_path):
    """Files written without flags (NULL) never reach the final views."""
    _write_parts_parquet(
        tmp_path / "parts" / "product=PROD" / "test_category=CP" / "sub_process=" /
        "lot_id=LOT1" / "wafer_id=W1" / "retest=0" / "data.parquet",
        [{"part_id": "P0", "part_txt": "", "lot_id": "LOT1", "wafer_id": "W1",
          "head_num": 1, "site_num": 1, "x_coord": 1, "y_coord": 1, "hard_bin": 1,
          "soft_bin": 1, "passed": True, "test_count": 1, "test_time": 1,
          "retest_num": 0, "retest_flag": None}])
    conn = _setup_conn(tmp_path)
    assert conn.execute("SELECT COUNT(*) FROM parts").fetchone()[0] == 1
    assert conn.execute("SELECT COUNT(*) FROM parts_final").fetchone()[0] == 0


def test_removed_tables_and_views_are_not_registered(tmp_path):
    _write_parts(tmp_path)
    registered = setup_views(duckdb.connect(":memory:"), tmp_path)
    assert {"parts", "parts_final"} <= set(registered)
    assert not {"wafers", "chipid", "chipid_final", "chipid_package"} & set(registered)


def test_workspace_example_mirrors_mounts():
    """query.py.example's materialize specs must not reference removed pieces."""
    ws = Path(__file__).resolve().parents[1] / "workspace"
    text = (ws / "query.py.example").read_text(encoding="utf-8")
    for gone in ("_DEDUP_UNIT", "_FT_IDENTITY", "chipid", "FROM wafers", "ROW_NUMBER"):
        assert gone not in text, gone
    assert text.count("WHERE retest_flag = 0") == 2   # parts_final + test_data_final

import json
import os
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from cdebite.ingestion.google_sheets.snapshot import (
    _normalize_rows,
    _table_from_rows,
    write_snapshot,
)


def test_normalize_rows_pads_short_rows_and_preserves_headers():
    headers, rows = _normalize_rows([" id ", "amount"], [["A1"], ["A2", 4]])

    assert headers == [" id ", "amount"]
    assert rows == [["A1", None], ["A2", 4]]


@pytest.mark.parametrize("headers", [[], ["id", ""], ["id", "id"]])
def test_normalize_rows_rejects_missing_or_duplicate_headers(headers):
    with pytest.raises(ValueError):
        _normalize_rows(headers, [])


def test_parquet_fallback_preserves_mixed_type_cells_as_json_strings():
    table = _table_from_rows(
        ["mixed"],
        [[1], ["one"]],
        {"dataset": "example"},
    )

    assert table.column("mixed").to_pylist() == ["1", '"one"']
    assert json.loads(table.schema.metadata[b"cdebite.json_encoded_columns"]) == [
        "mixed"
    ]


def test_write_snapshot_is_private_and_skips_unchanged_content(tmp_path):
    kwargs = {
        "dataset": "test_source",
        "spreadsheet_id": "test-id",
        "worksheet": "Sheet1",
        "headers": ["id", "value"],
        "rows": [["row-1", 1], ["row-2", 2]],
        "output_dir": tmp_path,
    }

    first = write_snapshot(**kwargs)
    second = write_snapshot(**kwargs)
    snapshot_dir = Path(first["snapshot_dir"])
    manifest = json.loads((snapshot_dir / "manifest.json").read_text())
    table = pq.read_table(snapshot_dir / "data.parquet")

    assert first["changed"] is True
    assert second["changed"] is False
    assert second["snapshot_dir"] == first["snapshot_dir"]
    assert manifest["row_count"] == 2
    assert table.column("id").to_pylist() == ["row-1", "row-2"]
    assert os.stat(snapshot_dir).st_mode & 0o777 == 0o700
    assert os.stat(snapshot_dir / "data.parquet").st_mode & 0o777 == 0o600


def test_write_snapshot_creates_new_version_when_content_changes(tmp_path):
    base = {
        "dataset": "test_source",
        "spreadsheet_id": "test-id",
        "worksheet": "Sheet1",
        "headers": ["id"],
        "output_dir": tmp_path,
    }

    first = write_snapshot(**base, rows=[["old"]])
    second = write_snapshot(**base, rows=[["new"]])

    assert first["changed"] is True
    assert second["changed"] is True
    assert first["snapshot_dir"] != second["snapshot_dir"]


def test_write_snapshot_refuses_to_make_an_existing_shared_directory_private(tmp_path):
    shared_dir = tmp_path / "shared"
    shared_dir.mkdir(mode=0o755)
    os.chmod(shared_dir, 0o755)

    with pytest.raises(PermissionError, match="must be private"):
        write_snapshot(
            dataset="test_source",
            spreadsheet_id="test-id",
            worksheet="Sheet1",
            headers=["id"],
            rows=[["row-1"]],
            output_dir=shared_dir,
        )

    assert shared_dir.stat().st_mode & 0o777 == 0o755

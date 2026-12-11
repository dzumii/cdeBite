from __future__ import annotations

import argparse
import hashlib
import json
import os
import stat
import tempfile
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from google.oauth2.service_account import Credentials
from googleapiclient.discovery import build


READONLY_SCOPE = "https://www.googleapis.com/auth/spreadsheets.readonly"
DEFAULT_OUTPUT_DIR = Path.home() / ".local" / "share" / "cdebite" / "raw" / "sheets"


@dataclass(frozen=True)
class SheetSource:
    dataset: str
    spreadsheet_id_env: str
    worksheet_env: str
    default_worksheet: str = "Sheet1"


SOURCES = (
    SheetSource(
        "courier_shifts",
        "CDEBITE_SHEETS_COURIER_SHIFTS_ID",
        "CDEBITE_SHEETS_COURIER_SHIFTS_WORKSHEET",
    ),
    SheetSource(
        "marketing_campaigns",
        "CDEBITE_SHEETS_MARKETING_CAMPAIGNS_ID",
        "CDEBITE_SHEETS_MARKETING_CAMPAIGNS_WORKSHEET",
    ),
    SheetSource(
        "restaurant_contracts",
        "CDEBITE_SHEETS_RESTAURANT_CONTRACTS_ID",
        "CDEBITE_SHEETS_RESTAURANT_CONTRACTS_WORKSHEET",
    ),
    SheetSource(
        "support_refunds",
        "CDEBITE_SHEETS_SUPPORT_REFUNDS_ID",
        "CDEBITE_SHEETS_SUPPORT_REFUNDS_WORKSHEET",
    ),
)


def _canonical_json(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def _normalize_rows(
    headers: list[Any],
    rows: list[list[Any]],
) -> tuple[list[str], list[list[Any]]]:
    column_names = [str(header) if header is not None else "" for header in headers]
    if not column_names or any(not name.strip() for name in column_names):
        raise ValueError("The worksheet must have a non-empty header in every column")
    if len(set(column_names)) != len(column_names):
        raise ValueError("The worksheet contains duplicate column headers")

    normalized_rows: list[list[Any]] = []
    for row_number, row in enumerate(rows, start=2):
        if len(row) > len(column_names):
            raise ValueError(
                f"Row {row_number} has more cells than the header row "
                f"({len(row)} > {len(column_names)})"
            )
        normalized_rows.append([*row, *([None] * (len(column_names) - len(row)))])
    return column_names, normalized_rows


def _table_from_rows(
    headers: list[str],
    rows: list[list[Any]],
    metadata: dict[str, Any],
) -> pa.Table:
    arrays: list[pa.Array] = []
    json_columns: list[str] = []
    for index, name in enumerate(headers):
        values = [row[index] for row in rows]
        try:
            arrays.append(pa.array(values))
        except (pa.ArrowInvalid, pa.ArrowTypeError):
            json_columns.append(name)
            arrays.append(
                pa.array(
                    [None if value is None else _canonical_json(value) for value in values],
                    type=pa.string(),
                )
            )

    schema_metadata = {
        key.encode("utf-8"): _canonical_json(value).encode("utf-8")
        for key, value in metadata.items()
    }
    schema_metadata[b"cdebite.json_encoded_columns"] = _canonical_json(
        json_columns
    ).encode("utf-8")
    return pa.Table.from_arrays(arrays, names=headers).replace_schema_metadata(
        schema_metadata
    )


def _content_digest(headers: list[str], rows: list[list[Any]]) -> str:
    encoded = _canonical_json({"headers": headers, "rows": rows}).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _ensure_private_directory(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    if path.is_symlink():
        raise PermissionError(f"Refusing to write snapshots through symlink: {path}")
    mode = stat.S_IMODE(path.stat().st_mode)
    if mode & 0o077:
        raise PermissionError(
            f"Snapshot directory must be private (mode 700): {path}; "
            f"current mode is {mode:o}"
        )


def _write_private_json(path: Path, document: dict[str, Any]) -> None:
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=".manifest-",
        suffix=".tmp",
        dir=path.parent,
    )
    temporary_path = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as file:
            os.fchmod(file.fileno(), 0o600)
            json.dump(document, file, ensure_ascii=False, indent=2)
            file.write("\n")
            file.flush()
            os.fsync(file.fileno())
        os.replace(temporary_path, path)
    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise


def _write_private_parquet(path: Path, table: pa.Table) -> None:
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=".data-",
        suffix=".parquet.tmp",
        dir=path.parent,
    )
    os.close(descriptor)
    temporary_path = Path(temporary_name)
    try:
        pq.write_table(table, temporary_path, compression="zstd")
        os.chmod(temporary_path, 0o600)
        os.replace(temporary_path, path)
    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise


def write_snapshot(
    *,
    dataset: str,
    spreadsheet_id: str,
    worksheet: str,
    headers: list[Any],
    rows: list[list[Any]],
    output_dir: Path,
) -> dict[str, Any]:
    column_names, normalized_rows = _normalize_rows(headers, rows)
    digest = _content_digest(column_names, normalized_rows)
    dataset_dir = output_dir / dataset
    _ensure_private_directory(output_dir)
    _ensure_private_directory(dataset_dir)

    for manifest_path in dataset_dir.glob("snapshot=*/manifest.json"):
        with manifest_path.open(encoding="utf-8") as file:
            previous = json.load(file)
        if previous.get("content_sha256") == digest:
            return {
                "dataset": dataset,
                "row_count": len(normalized_rows),
                "column_count": len(column_names),
                "changed": False,
                "snapshot_dir": str(manifest_path.parent),
            }

    extracted_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    snapshot_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}_{digest[:12]}"
    snapshot_dir = dataset_dir / f"snapshot={snapshot_id}"
    _ensure_private_directory(snapshot_dir)
    data_path = snapshot_dir / "data.parquet"
    manifest_path = snapshot_dir / "manifest.json"
    manifest = {
        "dataset": dataset,
        "source_system": "google_sheets",
        "spreadsheet_id": spreadsheet_id,
        "worksheet": worksheet,
        "extracted_at_utc": extracted_at,
        "row_count": len(normalized_rows),
        "column_count": len(column_names),
        "columns": column_names,
        "content_sha256": digest,
        "data_file": data_path.name,
        "value_render_option": "UNFORMATTED_VALUE",
        "date_time_render_option": "FORMATTED_STRING",
    }
    table_metadata = {
        key: value
        for key, value in manifest.items()
        if key not in {"data_file", "columns"}
    }

    _write_private_parquet(
        data_path,
        _table_from_rows(column_names, normalized_rows, table_metadata),
    )
    _write_private_json(manifest_path, manifest)
    return {
        "dataset": dataset,
        "row_count": len(normalized_rows),
        "column_count": len(column_names),
        "changed": True,
        "snapshot_dir": str(snapshot_dir),
    }


def _read_source(
    sheets_api: Any,
    source: SheetSource,
    spreadsheet_id: str,
    worksheet: str,
    output_dir: Path,
) -> dict[str, Any]:
    metadata = sheets_api.spreadsheets().get(
        spreadsheetId=spreadsheet_id,
        fields="sheets(properties(title))",
    ).execute(num_retries=3)
    worksheet_titles = [
        sheet["properties"]["title"] for sheet in metadata.get("sheets", [])
    ]
    if worksheet not in worksheet_titles:
        raise ValueError(
            f"Worksheet {worksheet!r} was not found for dataset {source.dataset}"
        )

    response = sheets_api.spreadsheets().values().get(
        spreadsheetId=spreadsheet_id,
        range=f"'{worksheet.replace(chr(39), chr(39) * 2)}'",
        valueRenderOption="UNFORMATTED_VALUE",
        dateTimeRenderOption="FORMATTED_STRING",
    ).execute(num_retries=3)
    values = response.get("values", [])
    if not values:
        raise ValueError(f"No header row returned for dataset {source.dataset}")
    return write_snapshot(
        dataset=source.dataset,
        spreadsheet_id=spreadsheet_id,
        worksheet=worksheet,
        headers=values[0],
        rows=values[1:],
        output_dir=output_dir,
    )


def extract_all(
    *,
    environ: dict[str, str] | None = None,
    output_dir: Path = DEFAULT_OUTPUT_DIR,
) -> list[dict[str, Any]]:
    environment = os.environ if environ is None else environ
    credential_path = environment.get("GOOGLE_APPLICATION_CREDENTIALS")
    if not credential_path:
        raise ValueError("GOOGLE_APPLICATION_CREDENTIALS is not set")
    if not Path(credential_path).is_file():
        raise FileNotFoundError("The configured Google service-account key was not found")

    configured_sources: list[tuple[SheetSource, str, str]] = []
    for source in SOURCES:
        spreadsheet_id = environment.get(source.spreadsheet_id_env)
        if not spreadsheet_id:
            raise ValueError(f"{source.spreadsheet_id_env} is not set")
        worksheet = environment.get(source.worksheet_env, source.default_worksheet)
        configured_sources.append((source, spreadsheet_id, worksheet))

    credentials = Credentials.from_service_account_file(
        credential_path,
        scopes=[READONLY_SCOPE],
    )
    sheets_api = build(
        "sheets",
        "v4",
        credentials=credentials,
        cache_discovery=False,
    )
    _ensure_private_directory(output_dir)

    return [
        _read_source(sheets_api, source, spreadsheet_id, worksheet, output_dir)
        for source, spreadsheet_id, worksheet in configured_sources
    ]


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Create private, versioned local Parquet snapshots of CDEBite Sheets."
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help=f"Local snapshot directory (default: {DEFAULT_OUTPUT_DIR})",
    )
    arguments = parser.parse_args()

    results = extract_all(output_dir=arguments.output_dir)
    for result in results:
        action = "saved" if result["changed"] else "unchanged"
        print(
            f"{action}: {result['dataset']} "
            f"rows={result['row_count']} columns={result['column_count']} "
            f"path={result['snapshot_dir']}"
        )


if __name__ == "__main__":
    main()

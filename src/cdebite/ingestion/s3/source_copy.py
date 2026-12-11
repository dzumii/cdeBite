from __future__ import annotations

import argparse
import hashlib
import json
import os
import stat
import tempfile
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Any

import boto3


DEFAULT_BUCKET = "cde-capstone-project"
DEFAULT_REGION = "eu-central-1"
DEFAULT_OUTPUT_DIR = Path.home() / ".local" / "share" / "cdebite" / "raw" / "s3"
DATASET_PREFIXES = {
    "app_events": "cdebite/app_events/",
    "driver_gps_pings": "cdebite/driver_gps_pings/",
}
CHUNK_SIZE = 1024 * 1024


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


def _ensure_private_subdirectories(root: Path, path: Path) -> None:
    try:
        relative = path.relative_to(root)
    except ValueError as error:
        raise ValueError("Object directories must remain inside their dataset directory") from error

    current = root
    for part in relative.parts:
        current = current / part
        current.mkdir(exist_ok=True, mode=0o700)
        if current.is_symlink() or not current.is_dir():
            raise PermissionError(f"Refusing unsafe local object directory: {current}")
        os.chmod(current, 0o700)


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


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(CHUNK_SIZE), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _source_timestamp(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="seconds")


def _destination_path(
    dataset_dir: Path,
    prefix: str,
    key: str,
    etag: str,
    size: int,
) -> Path:
    if not key.startswith(prefix):
        raise ValueError(f"S3 object is outside the configured dataset prefix: {key}")
    relative_key = key[len(prefix) :]
    relative_path = PurePosixPath(relative_key)
    if (
        not relative_key
        or relative_path.is_absolute()
        or "\\" in relative_key
        or any(part in {"", ".", ".."} for part in relative_path.parts)
    ):
        raise ValueError("S3 object key is not a safe relative path")
    version_id = hashlib.sha256(f"{etag}\0{size}".encode("utf-8")).hexdigest()[:16]
    return (
        dataset_dir
        / "objects"
        / Path(*relative_path.parts)
        / f"version={version_id}"
        / "data.parquet"
    )


def _list_parquet_objects(
    s3: Any,
    bucket: str,
    prefix: str,
) -> tuple[list[dict[str, Any]], int]:
    paginator = s3.get_paginator("list_objects_v2")
    objects: list[dict[str, Any]] = []
    ignored_count = 0
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            if not item["Key"].lower().endswith(".parquet"):
                ignored_count += 1
                continue
            objects.append(item)
    objects.sort(key=lambda item: item["Key"])
    if not objects:
        raise FileNotFoundError(f"No Parquet objects found under configured prefix {prefix}")
    return objects, ignored_count


def _existing_copy_is_valid(
    data_path: Path,
    manifest_path: Path,
    *,
    etag: str,
    size: int,
    last_modified: str,
) -> dict[str, Any] | None:
    if not data_path.is_file() or not manifest_path.is_file():
        return None
    with manifest_path.open(encoding="utf-8") as file:
        manifest = json.load(file)
    if (
        manifest.get("source_etag") != etag
        or manifest.get("source_size_bytes") != size
        or manifest.get("source_last_modified_utc") != last_modified
        or data_path.stat().st_size != size
    ):
        return None
    if _sha256_file(data_path) != manifest.get("local_sha256"):
        return None
    return manifest


def _download_object(
    s3: Any,
    *,
    bucket: str,
    item: dict[str, Any],
    destination: Path,
) -> str:
    response = s3.get_object(
        Bucket=bucket,
        Key=item["Key"],
        IfMatch=item["ETag"],
    )
    response_etag = response.get("ETag")
    if response_etag is not None and response_etag != item["ETag"]:
        response["Body"].close()
        raise RuntimeError("S3 object changed between listing and download")
    if response.get("ContentLength") != item["Size"]:
        response["Body"].close()
        raise IOError("Downloaded S3 object size does not match the listed object size")

    descriptor, temporary_name = tempfile.mkstemp(
        prefix=".download-",
        suffix=".tmp",
        dir=destination.parent,
    )
    temporary_path = Path(temporary_name)
    digest = hashlib.sha256()
    bytes_written = 0
    body = response["Body"]
    try:
        with os.fdopen(descriptor, "wb") as file:
            os.fchmod(file.fileno(), 0o600)
            while True:
                chunk = body.read(CHUNK_SIZE)
                if not chunk:
                    break
                file.write(chunk)
                digest.update(chunk)
                bytes_written += len(chunk)
            file.flush()
            os.fsync(file.fileno())
        if bytes_written != item["Size"]:
            raise IOError("Downloaded S3 object size does not match the listed object size")
        os.replace(temporary_path, destination)
    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise
    finally:
        body.close()
    return digest.hexdigest()


def copy_dataset(
    s3: Any,
    *,
    bucket: str = DEFAULT_BUCKET,
    dataset: str,
    output_dir: Path = DEFAULT_OUTPUT_DIR,
) -> dict[str, Any]:
    if dataset not in DATASET_PREFIXES:
        raise ValueError(f"Dataset is not in the approved copy list: {dataset}")
    prefix = DATASET_PREFIXES[dataset]
    dataset_dir = output_dir / dataset
    _ensure_private_directory(output_dir)
    _ensure_private_directory(dataset_dir)

    objects, ignored_count = _list_parquet_objects(s3, bucket, prefix)
    entries: list[dict[str, Any]] = []
    downloaded_count = 0
    unchanged_count = 0
    total_bytes = 0

    for item in objects:
        key = item["Key"]
        etag = item["ETag"]
        size = item["Size"]
        last_modified = _source_timestamp(item["LastModified"])
        data_path = _destination_path(dataset_dir, prefix, key, etag, size)
        _ensure_private_subdirectories(dataset_dir, data_path.parent)
        manifest_path = data_path.with_name("manifest.json")
        relative_data_path = data_path.relative_to(dataset_dir).as_posix()

        prior_manifest = _existing_copy_is_valid(
            data_path,
            manifest_path,
            etag=etag,
            size=size,
            last_modified=last_modified,
        )
        if prior_manifest is None:
            local_sha256 = _download_object(
                s3,
                bucket=bucket,
                item=item,
                destination=data_path,
            )
            object_manifest = {
                "source_bucket": bucket,
                "source_key": key,
                "source_etag": etag,
                "source_size_bytes": size,
                "source_last_modified_utc": last_modified,
                "local_sha256": local_sha256,
                "local_file": "data.parquet",
            }
            _write_private_json(manifest_path, object_manifest)
            downloaded_count += 1
        else:
            local_sha256 = prior_manifest["local_sha256"]
            unchanged_count += 1

        total_bytes += size
        entries.append(
            {
                "source_key": key,
                "source_etag": etag,
                "source_size_bytes": size,
                "source_last_modified_utc": last_modified,
                "local_sha256": local_sha256,
                "local_file": relative_data_path,
            }
        )

    inventory = {
        "source_bucket": bucket,
        "source_prefix": prefix,
        "dataset": dataset,
        "listed_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "parquet_object_count": len(objects),
        "ignored_non_parquet_object_count": ignored_count,
        "total_size_bytes": total_bytes,
        "objects": entries,
    }
    _write_private_json(dataset_dir / "inventory.json", inventory)
    return {
        "dataset": dataset,
        "parquet_object_count": len(objects),
        "downloaded_count": downloaded_count,
        "unchanged_count": unchanged_count,
        "ignored_non_parquet_count": ignored_count,
        "total_size_bytes": total_bytes,
        "local_dir": str(dataset_dir),
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Copy the approved source S3 Parquet prefixes to private local storage."
    )
    parser.add_argument("--bucket", default=DEFAULT_BUCKET)
    parser.add_argument(
        "--region",
        default=os.environ.get("AWS_REGION")
        or os.environ.get("AWS_DEFAULT_REGION")
        or DEFAULT_REGION,
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help=f"Local copy directory (default: {DEFAULT_OUTPUT_DIR})",
    )
    parser.add_argument(
        "--dataset",
        choices=["all", *DATASET_PREFIXES],
        default="all",
    )
    arguments = parser.parse_args()

    profile_name = os.environ.get("AWS_PROFILE")
    session = boto3.Session(
        profile_name=profile_name,
        region_name=arguments.region,
    )
    s3 = session.client("s3")
    selected_datasets = (
        list(DATASET_PREFIXES)
        if arguments.dataset == "all"
        else [arguments.dataset]
    )
    for dataset in selected_datasets:
        result = copy_dataset(
            s3,
            bucket=arguments.bucket,
            dataset=dataset,
            output_dir=arguments.output_dir,
        )
        print(
            f"complete: {result['dataset']} "
            f"objects={result['parquet_object_count']} "
            f"downloaded={result['downloaded_count']} "
            f"unchanged={result['unchanged_count']} "
            f"bytes={result['total_size_bytes']} "
            f"path={result['local_dir']}"
        )


if __name__ == "__main__":
    main()

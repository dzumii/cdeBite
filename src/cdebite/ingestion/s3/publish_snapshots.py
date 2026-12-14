from __future__ import annotations

import hashlib
import os
from pathlib import Path
from typing import Any

from boto3.s3.transfer import TransferConfig
from botocore.exceptions import ClientError


DEFAULT_PREFIX = "snapshots"
CHUNK_SIZE = 1024 * 1024
TRANSFER_CONFIG = TransferConfig(
    multipart_threshold=64 * 1024 * 1024,
    multipart_chunksize=64 * 1024 * 1024,
)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(CHUNK_SIZE), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _snapshot_files(raw_root: Path) -> list[Path]:
    if raw_root.is_symlink():
        raise PermissionError(f"Refusing to publish snapshots through symlink: {raw_root}")
    if not raw_root.is_dir():
        raise FileNotFoundError(f"Snapshot directory does not exist: {raw_root}")

    files: list[Path] = []
    for path in raw_root.rglob("*"):
        if path.is_symlink():
            raise PermissionError(f"Refusing to publish symlink: {path}")
        if any(part.startswith(".pending-") for part in path.relative_to(raw_root).parts):
            continue
        if path.is_file() and not path.name.endswith(".tmp"):
            files.append(path)

    if not files:
        raise FileNotFoundError(f"No completed snapshot files found under: {raw_root}")
    return sorted(files)


def _existing_object_matches(
    s3: Any,
    *,
    bucket: str,
    key: str,
    size: int,
    sha256: str,
) -> bool:
    try:
        response = s3.head_object(Bucket=bucket, Key=key)
    except ClientError as error:
        error_code = error.response.get("Error", {}).get("Code")
        status_code = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if error_code in {"404", "NoSuchKey", "NotFound"} or status_code == 404:
            return False
        raise

    metadata = response.get("Metadata", {})
    return (
        response.get("ContentLength") == size
        and metadata.get("sha256") == sha256
    )


def publish_snapshots(
    s3: Any,
    *,
    bucket: str,
    raw_root: Path,
    prefix: str = DEFAULT_PREFIX,
) -> dict[str, int | str]:
    normalized_prefix = prefix.strip("/")
    if (
        not normalized_prefix
        or "\\" in normalized_prefix
        or any(part in {"", ".", ".."} for part in normalized_prefix.split("/"))
    ):
        raise ValueError("Snapshot prefix must be a safe relative S3 prefix")

    root = Path(raw_root)
    files = _snapshot_files(root)
    uploaded_count = 0
    unchanged_count = 0
    total_bytes = 0

    for path in files:
        relative_path = path.relative_to(root).as_posix()
        key = f"{normalized_prefix}/{relative_path}"
        initial_stat = path.stat()
        size = initial_stat.st_size
        sha256 = _sha256_file(path)

        if _existing_object_matches(
            s3,
            bucket=bucket,
            key=key,
            size=size,
            sha256=sha256,
        ):
            unchanged_count += 1
            total_bytes += size
            continue

        s3.upload_file(
            os.fspath(path),
            bucket,
            key,
            ExtraArgs={"Metadata": {"sha256": sha256}},
            Config=TRANSFER_CONFIG,
        )
        final_stat = path.stat()
        if final_stat.st_size != size or _sha256_file(path) != sha256:
            raise RuntimeError(f"Snapshot changed while being published: {path}")

        uploaded_count += 1
        total_bytes += size

    return {
        "bucket": bucket,
        "prefix": normalized_prefix,
        "file_count": len(files),
        "uploaded_count": uploaded_count,
        "unchanged_count": unchanged_count,
        "total_size_bytes": total_bytes,
    }

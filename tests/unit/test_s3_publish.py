from pathlib import Path

import pytest
from botocore.exceptions import ClientError

from cdebite.ingestion.s3.publish_snapshots import publish_snapshots


class MemoryS3:
    def __init__(self):
        self.objects = {}
        self.uploaded_keys = []

    def head_object(self, *, Bucket, Key):
        try:
            body, metadata = self.objects[(Bucket, Key)]
        except KeyError as error:
            raise ClientError(
                {
                    "Error": {"Code": "404", "Message": "Not Found"},
                    "ResponseMetadata": {"HTTPStatusCode": 404},
                },
                "HeadObject",
            ) from error
        return {"ContentLength": len(body), "Metadata": metadata}

    def upload_file(self, filename, bucket, key, *, ExtraArgs, Config):
        body = Path(filename).read_bytes()
        self.objects[(bucket, key)] = (body, ExtraArgs["Metadata"])
        self.uploaded_keys.append(key)


def test_publish_snapshots_uploads_changed_files_and_skips_identical_files(tmp_path):
    raw_root = tmp_path / "raw"
    snapshot = raw_root / "postgres" / "orders" / "snapshot=20261214T000000Z_test"
    snapshot.mkdir(parents=True)
    (snapshot / "data.parquet").write_bytes(b"parquet-data")
    (snapshot / "manifest.json").write_text('{"row_count": 1}\n')
    s3 = MemoryS3()

    first = publish_snapshots(
        s3,
        bucket="project-raw",
        raw_root=raw_root,
    )
    second = publish_snapshots(
        s3,
        bucket="project-raw",
        raw_root=raw_root,
    )

    assert first["file_count"] == 2
    assert first["uploaded_count"] == 2
    assert first["unchanged_count"] == 0
    assert second["uploaded_count"] == 0
    assert second["unchanged_count"] == 2
    assert s3.uploaded_keys == [
        "snapshots/postgres/orders/snapshot=20261214T000000Z_test/data.parquet",
        "snapshots/postgres/orders/snapshot=20261214T000000Z_test/manifest.json",
    ]

    (snapshot / "data.parquet").write_bytes(b"updated-parquet-data")
    third = publish_snapshots(
        s3,
        bucket="project-raw",
        raw_root=raw_root,
    )
    assert third["uploaded_count"] == 1
    assert third["unchanged_count"] == 1


def test_publish_snapshots_refuses_symlinks_and_unsafe_prefixes(tmp_path):
    raw_root = tmp_path / "raw"
    raw_root.mkdir()
    target = tmp_path / "outside.txt"
    target.write_text("not a snapshot")
    (raw_root / "linked.txt").symlink_to(target)

    with pytest.raises(PermissionError, match="symlink"):
        publish_snapshots(MemoryS3(), bucket="project-raw", raw_root=raw_root)

    (raw_root / "linked.txt").unlink()
    with pytest.raises(ValueError, match="safe relative"):
        publish_snapshots(
            MemoryS3(),
            bucket="project-raw",
            raw_root=raw_root,
            prefix="../outside",
        )

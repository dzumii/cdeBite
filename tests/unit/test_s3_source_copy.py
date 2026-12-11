import hashlib
import io
import json
import os
from datetime import datetime, timezone

import pytest

from cdebite.ingestion.s3.source_copy import (
    _destination_path,
    copy_dataset,
)


SOURCE_KEY = (
    "cdebite/app_events/year=2026/month=10/day=01/"
    "part-000.snappy.parquet"
)
SOURCE_BYTES = b"example parquet bytes"
SOURCE_ETAG = '"opaque-etag"'


class FakePaginator:
    def __init__(self, objects):
        self.objects = objects

    def paginate(self, **kwargs):
        yield {"Contents": self.objects}


class FakeS3:
    def __init__(self, objects):
        self.objects = objects
        self.download_count = 0

    def get_paginator(self, operation_name):
        assert operation_name == "list_objects_v2"
        return FakePaginator(self.objects)

    def get_object(self, *, Bucket, Key, IfMatch):
        assert Bucket == "cde-capstone-project"
        assert Key == SOURCE_KEY
        assert IfMatch == SOURCE_ETAG
        self.download_count += 1
        return {
            "ETag": SOURCE_ETAG,
            "ContentLength": len(SOURCE_BYTES),
            "Body": io.BytesIO(SOURCE_BYTES),
        }


def source_objects():
    return [
        {
            "Key": SOURCE_KEY,
            "ETag": SOURCE_ETAG,
            "Size": len(SOURCE_BYTES),
            "LastModified": datetime(2026, 11, 25, tzinfo=timezone.utc),
        },
        {
            "Key": "cdebite/app_events/_SUCCESS",
            "ETag": '"ignored"',
            "Size": 0,
            "LastModified": datetime(2026, 11, 25, tzinfo=timezone.utc),
        },
    ]


def test_copy_dataset_downloads_private_raw_bytes_and_reuses_unchanged_object(
    tmp_path,
):
    s3 = FakeS3(source_objects())

    first = copy_dataset(s3, dataset="app_events", output_dir=tmp_path)
    second = copy_dataset(s3, dataset="app_events", output_dir=tmp_path)
    inventory = json.loads(
        (tmp_path / "app_events" / "inventory.json").read_text()
    )
    copied_path = tmp_path / "app_events" / inventory["objects"][0]["local_file"]

    assert first["downloaded_count"] == 1
    assert first["ignored_non_parquet_count"] == 1
    assert second["downloaded_count"] == 0
    assert second["unchanged_count"] == 1
    assert s3.download_count == 1
    assert copied_path.read_bytes() == SOURCE_BYTES
    assert inventory["objects"][0]["local_sha256"] == hashlib.sha256(
        SOURCE_BYTES
    ).hexdigest()
    assert copied_path.stat().st_mode & 0o777 == 0o600
    current = copied_path.parent
    while current != tmp_path / "app_events":
        assert current.stat().st_mode & 0o777 == 0o700
        current = current.parent


@pytest.mark.parametrize(
    "key",
    [
        "cdebite/app_events/../outside.parquet",
        "cdebite/app_events//outside.parquet",
        "other-prefix/file.parquet",
    ],
)
def test_destination_rejects_unsafe_or_out_of_prefix_keys(tmp_path, key):
    with pytest.raises(ValueError):
        _destination_path(
            tmp_path,
            "cdebite/app_events/",
            key,
            SOURCE_ETAG,
            len(SOURCE_BYTES),
        )


def test_copy_dataset_refuses_shared_output_directory(tmp_path):
    shared_dir = tmp_path / "shared"
    shared_dir.mkdir(mode=0o755)
    os.chmod(shared_dir, 0o755)

    with pytest.raises(PermissionError, match="must be private"):
        copy_dataset(FakeS3(source_objects()), dataset="app_events", output_dir=shared_dir)

    assert shared_dir.stat().st_mode & 0o777 == 0o755

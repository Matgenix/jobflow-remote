import io

import pytest


def test_download_dir_refuses_traversal(s3_storage, tmp_path):
    from jobflow_remote.remote.storage import StorageError

    client = s3_storage._get_client()
    client.put_object(Bucket="jf-bucket", Key="proj/d/../../evil.txt", Body=b"x")
    with pytest.raises(StorageError, match="outside target directory"):
        s3_storage.download_dir("/d", tmp_path / "dst")


def test_pagination_and_sibling_folders(s3_storage, tmp_path, monkeypatch):
    for name in ("d/a.txt", "d/b.txt", "d/sub/c.txt", "dd/keep.txt"):
        s3_storage.put(io.BytesIO(b"x"), name)
    client = s3_storage._get_client()
    list_objects = client.list_objects_v2
    monkeypatch.setattr(
        client, "list_objects_v2", lambda **kw: list_objects(**{**kw, "MaxKeys": 1})
    )

    assert sorted(s3_storage.listdir("/d")) == ["a.txt", "b.txt", "sub"]
    s3_storage.download_dir("/d", tmp_path / "dst")
    assert (tmp_path / "dst" / "sub" / "c.txt").is_file()
    assert not (tmp_path / "dst" / "keep.txt").exists()

    assert s3_storage.rmtree("/d", raise_on_error=True)
    assert s3_storage.listdir("/d") == []
    assert s3_storage.exists("/dd/keep.txt")


def test_as_container_dict():
    from jobflow_remote.remote.storage import S3Storage

    storage = S3Storage(bucket="b", prefix="p", profile_name="profile")
    assert S3Storage.from_dict(storage.as_dict()) == storage
    # the profile does not exist in the container
    container_storage = S3Storage.from_dict(storage.as_container_dict())
    assert container_storage == S3Storage(bucket="b", prefix="p")


def test_errors(s3_storage, tmp_path, monkeypatch):
    import sys

    from boto3.exceptions import S3UploadFailedError
    from botocore.exceptions import ClientError

    from jobflow_remote.remote.storage import S3Storage, StorageError

    def raise_forbidden(**kwargs):
        raise ClientError({"Error": {"Code": "403"}}, "HeadObject")

    def raise_upload_error(*args):
        raise S3UploadFailedError("FAKE ERROR")

    client = s3_storage._get_client()
    monkeypatch.setattr(client, "head_object", raise_forbidden)
    with pytest.raises(StorageError, match="Failed to check"):
        s3_storage.exists("/a.txt")

    monkeypatch.setattr(client, "upload_file", raise_upload_error)
    with pytest.raises(StorageError, match="FAKE ERROR"):
        s3_storage.put(tmp_path / "a.txt", "/a.txt")

    assert s3_storage.test() is None
    assert "Error accessing S3 bucket 'missing'" in S3Storage(bucket="missing").test()

    monkeypatch.setitem(sys.modules, "boto3", None)
    with pytest.raises(ImportError, match="pip install boto3"):
        S3Storage(bucket="b").connect()

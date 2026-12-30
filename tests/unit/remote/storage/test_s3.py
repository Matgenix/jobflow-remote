import io

import pytest


def test_put_get(s3_storage, tmp_path):
    s3_storage.put(io.BytesIO(b"abc"), "/jf_work/job/a.txt")
    assert s3_storage.exists("/jf_work/job/a.txt")
    assert s3_storage.exists("/jf_work/job")
    assert not s3_storage.exists("/jf_work/job/a")

    s3_storage.get("/jf_work/job/a.txt", tmp_path / "sub" / "a.txt")
    assert (tmp_path / "sub" / "a.txt").read_text() == "abc"

    s3_storage.put(tmp_path / "sub" / "a.txt", "b.txt")
    file_obj = io.BytesIO()
    s3_storage.get("b.txt", file_obj)
    assert file_obj.getvalue() == b"abc"

    with pytest.raises(FileNotFoundError):
        s3_storage.get("/jf_work/job/missing.txt", tmp_path / "missing.txt")

    s3_storage.remove("/jf_work/job/a.txt")
    assert not s3_storage.exists("/jf_work/job")
    s3_storage.remove("/jf_work/job/a.txt")  # no error if the file does not exist


def test_upload_download_dir(s3_storage, tmp_path):
    src = tmp_path / "src"
    (src / "sub").mkdir(parents=True)
    (src / "a.txt").write_text("a")
    (src / "skip.txt").write_text("skip")
    (src / "sub" / "b.txt").write_text("b")
    (src / "broken_link").symlink_to(tmp_path / "does_not_exist")
    (src / "file_link").symlink_to(src / "a.txt")
    (src / "folder_link").symlink_to(src / "sub")

    s3_storage.upload_dir(src, "/jf_work/job", skip_files={"skip.txt"})
    assert set(s3_storage.listdir("/jf_work/job")) == {"a.txt", "sub"}

    dst = tmp_path / "dst"
    s3_storage.download_dir("/jf_work/job", dst)
    assert (dst / "a.txt").read_text() == "a"
    assert (dst / "sub" / "b.txt").read_text() == "b"

    with pytest.raises(FileNotFoundError):
        s3_storage.upload_dir(tmp_path / "does_not_exist", "/jf_work/job")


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


def test_safe_remove_job_files(s3_storage):
    from jobflow_remote.utils.remote import UnsafeDeletionError, safe_remove_job_files

    s3_storage.put(io.BytesIO(b"{}"), "/jf_work/job/jfremote_in.json")
    assert safe_remove_job_files(s3_storage, "/jf_work/job", raise_on_error=True)
    assert s3_storage.listdir("/jf_work/job") == []

    s3_storage.put(io.BytesIO(b"x"), "/jf_work/other/file.txt")
    with pytest.raises(UnsafeDeletionError):
        safe_remove_job_files(s3_storage, "/jf_work/other", raise_on_error=True)


@pytest.mark.parametrize("prefix", ["", "/p//q/"])
def test_paths(prefix):
    from jobflow_remote.remote.storage import S3Storage

    storage = S3Storage(bucket="b", prefix=prefix)
    root = "s3://b/p/q" if prefix else "s3://b"
    assert storage.get_uri("/a/./b//c.txt/") == f"{root}/a/b/c.txt"
    assert storage.get_uri("/") == root

    with pytest.raises(ValueError, match=r"\.\."):
        storage.get_uri("/a/../b")
    # the path of a file cannot be empty, also if there is a prefix
    for method, args in (
        (storage.put, (io.BytesIO(), "")),
        (storage.get, ("/", io.BytesIO())),
        (storage.remove, (".",)),
    ):
        with pytest.raises(ValueError, match="must not be empty"):
            method(*args)
    # the root of the storage cannot be deleted
    assert storage.rmtree("/") is False
    with pytest.raises(ValueError, match="root of the storage"):
        storage.rmtree("/", raise_on_error=True)


def test_init_and_serialization():
    from jobflow_remote.remote.storage import S3Storage

    with pytest.raises(ValueError, match="must not be empty"):
        S3Storage(bucket=" ")
    with pytest.raises(ValueError, match=r"\.\."):
        S3Storage(bucket="b", prefix="a/../b")

    storage = S3Storage(bucket="b", prefix="/p/", profile_name="profile")
    assert storage == S3Storage(bucket="b", prefix="p", profile_name="profile")
    assert storage != S3Storage(bucket="b2", prefix="p", profile_name="profile")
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

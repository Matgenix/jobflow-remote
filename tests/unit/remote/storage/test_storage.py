import io

import pytest

from jobflow_remote.remote.storage import GCSStorage, S3Storage


@pytest.fixture(params=["s3_storage", "gcs_storage"])
def storage(request):
    return request.getfixturevalue(request.param)


def test_put_get(storage, tmp_path):
    storage.put(io.BytesIO(b"abc"), "/jf_work/job/a.txt")
    assert storage.exists("/jf_work/job/a.txt")
    assert storage.exists("/jf_work/job")
    assert storage.exists("/")
    assert not storage.exists("/jf_work/job/a")

    storage.get("/jf_work/job/a.txt", tmp_path / "sub" / "a.txt")
    assert (tmp_path / "sub" / "a.txt").read_text() == "abc"

    storage.put(tmp_path / "sub" / "a.txt", "b.txt")
    file_obj = io.BytesIO()
    storage.get("b.txt", file_obj)
    assert file_obj.getvalue() == b"abc"

    with pytest.raises(FileNotFoundError):
        storage.get("/jf_work/job/missing.txt", tmp_path / "missing.txt")
    assert not (tmp_path / "missing.txt").exists()

    storage.remove("/jf_work/job/a.txt")
    assert not storage.exists("/jf_work/job")
    storage.remove("/jf_work/job/a.txt")


def test_dirs(storage, tmp_path):
    src = tmp_path / "src"
    (src / "sub").mkdir(parents=True)
    (src / "a.txt").write_text("a")
    (src / "skip.txt").write_text("skip")
    (src / "sub" / "b.txt").write_text("b")
    (src / "broken_link").symlink_to(tmp_path / "does_not_exist")
    (src / "file_link").symlink_to(src / "a.txt")
    (src / "folder_link").symlink_to(src / "sub")
    storage.put(io.BytesIO(b"x"), "/jf_work/job2/keep.txt")

    storage.upload_dir(src, "/jf_work/job", skip_files={"skip.txt"})
    assert sorted(storage.listdir("/jf_work/job")) == ["a.txt", "sub"]
    assert sorted(storage.listdir("/jf_work")) == ["job", "job2"]

    dst = tmp_path / "dst"
    storage.download_dir("/jf_work/job", dst)
    assert (dst / "a.txt").read_text() == "a"
    assert (dst / "sub" / "b.txt").read_text() == "b"
    assert not (dst / "keep.txt").exists()

    with pytest.raises(FileNotFoundError):
        storage.upload_dir(tmp_path / "does_not_exist", "/jf_work/job")

    assert storage.rmtree("/jf_work/job", raise_on_error=True)
    assert storage.listdir("/jf_work") == ["job2"]


def test_safe_remove_job_files(storage):
    from jobflow_remote.utils.remote import UnsafeDeletionError, safe_remove_job_files

    storage.put(io.BytesIO(b"{}"), "/jf_work/job/jfremote_in.json")
    assert safe_remove_job_files(storage, "/jf_work/job", raise_on_error=True)
    assert storage.listdir("/jf_work/job") == []

    storage.put(io.BytesIO(b"x"), "/jf_work/other/file.txt")
    with pytest.raises(UnsafeDeletionError):
        safe_remove_job_files(storage, "/jf_work/other", raise_on_error=True)


@pytest.mark.parametrize(
    ("storage_cls", "scheme"), [(S3Storage, "s3"), (GCSStorage, "gs")]
)
@pytest.mark.parametrize("prefix", ["", "/p//q/"])
def test_paths(storage_cls, scheme, prefix):
    storage = storage_cls(bucket="b", prefix=prefix)
    root = f"{scheme}://b" + ("/p/q" if prefix else "")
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


@pytest.mark.parametrize("storage_cls", [S3Storage, GCSStorage])
def test_init_and_serialization(storage_cls):
    with pytest.raises(ValueError, match="must not be empty"):
        storage_cls(bucket=" ")
    with pytest.raises(ValueError, match=r"\.\."):
        storage_cls(bucket="b", prefix="a/../b")

    storage = storage_cls(bucket="b", prefix="/p/")
    assert storage == storage_cls(bucket="b", prefix="p")
    assert storage != storage_cls(bucket="b2", prefix="p")
    assert storage_cls.from_dict(storage.as_dict()) == storage
    assert storage_cls.from_dict(storage.as_container_dict()) == storage

import io

import pytest


def test_put_get(gcs_storage, tmp_path):
    gcs_storage.put(io.BytesIO(b"abc"), "/jf_work/job/a.txt")
    assert gcs_storage.exists("/jf_work/job/a.txt")
    assert gcs_storage.exists("/jf_work/job")
    assert gcs_storage.exists("/")
    assert not gcs_storage.exists("/jf_work/job/a")

    gcs_storage.get("/jf_work/job/a.txt", tmp_path / "sub" / "a.txt")
    assert (tmp_path / "sub" / "a.txt").read_text() == "abc"

    gcs_storage.put(tmp_path / "sub" / "a.txt", "b.txt")
    file_obj = io.BytesIO()
    gcs_storage.get("b.txt", file_obj)
    assert file_obj.getvalue() == b"abc"

    with pytest.raises(FileNotFoundError):
        gcs_storage.get("/jf_work/job/missing.txt", tmp_path / "missing.txt")
    assert not (tmp_path / "missing.txt").exists()

    gcs_storage.remove("/jf_work/job/a.txt")
    assert not gcs_storage.exists("/jf_work/job")
    gcs_storage.remove("/jf_work/job/a.txt")


def test_dirs(gcs_storage, tmp_path):
    src = tmp_path / "src"
    (src / "sub").mkdir(parents=True)
    (src / "a.txt").write_text("a")
    (src / "skip.txt").write_text("skip")
    (src / "sub" / "b.txt").write_text("b")
    (src / "broken_link").symlink_to(tmp_path / "does_not_exist")
    gcs_storage.put(io.BytesIO(b"x"), "/jf_work/job2/keep.txt")

    gcs_storage.upload_dir(src, "/jf_work/job", skip_files={"skip.txt"})
    assert sorted(gcs_storage.listdir("/jf_work/job")) == ["a.txt", "sub"]
    assert sorted(gcs_storage.listdir("/jf_work")) == ["job", "job2"]

    dst = tmp_path / "dst"
    gcs_storage.download_dir("/jf_work/job", dst)
    assert (dst / "a.txt").read_text() == "a"
    assert (dst / "sub" / "b.txt").read_text() == "b"
    assert not (dst / "keep.txt").exists()

    with pytest.raises(FileNotFoundError):
        gcs_storage.upload_dir(tmp_path / "does_not_exist", "/jf_work/job")

    assert gcs_storage.rmtree("/jf_work/job", raise_on_error=True)
    assert gcs_storage.listdir("/jf_work") == ["job2"]


def test_download_dir_refuses_traversal(gcs_storage, tmp_path, monkeypatch):
    from google.cloud.storage import Blob

    from jobflow_remote.remote.storage import StorageError

    blob = Blob("proj/d/../../evil.txt", bucket=None)
    client = gcs_storage._get_client()
    monkeypatch.setattr(client, "list_blobs", lambda *args, **kwargs: [blob])
    with pytest.raises(StorageError, match="outside target directory"):
        gcs_storage.download_dir("/d", tmp_path / "dst")


@pytest.mark.parametrize("prefix", ["", "/p//q/"])
def test_paths(prefix):
    from jobflow_remote.remote.storage import GCSStorage

    storage = GCSStorage(bucket="b", prefix=prefix)
    root = "gs://b/p/q" if prefix else "gs://b"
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
    from jobflow_remote.remote.storage import GCSStorage

    with pytest.raises(ValueError, match="must not be empty"):
        GCSStorage(bucket=" ")

    storage = GCSStorage(bucket="b", prefix="/p/", project_id="project")
    assert storage == GCSStorage(bucket="b", prefix="p", project_id="project")
    assert storage != GCSStorage(bucket="b2", prefix="p", project_id="project")
    assert GCSStorage.from_dict(storage.as_dict()) == storage
    assert GCSStorage.from_dict(storage.as_container_dict()) == storage


def test_errors(gcs_storage, tmp_path, monkeypatch):
    import sys

    from google.api_core.exceptions import Forbidden
    from google.cloud.storage import Blob

    from jobflow_remote.remote.storage import GCSStorage, StorageError

    assert gcs_storage.test() is None
    missing = GCSStorage(bucket="missing", project_id="jf-project")
    assert "Error accessing Google Cloud Storage bucket 'missing'" in missing.test()

    def raise_forbidden(*args, **kwargs):
        raise Forbidden("FAKE ERROR")

    gcs_storage.put(io.BytesIO(b"x"), "/d/a.txt")
    for name in ("upload_from_file", "download_to_filename", "delete", "exists"):
        monkeypatch.setattr(Blob, name, raise_forbidden)
    for method, args in (
        (gcs_storage.put, (io.BytesIO(), "/d/a.txt")),
        (gcs_storage.get, ("/d/a.txt", tmp_path / "a.txt")),
        (gcs_storage.download_dir, ("/d", tmp_path)),
        (gcs_storage.exists, ("/d/a.txt",)),
        (gcs_storage.remove, ("/d/a.txt",)),
        (gcs_storage.rmtree, ("/d", True)),
    ):
        with pytest.raises(StorageError, match="FAKE ERROR"):
            method(*args)
    assert gcs_storage.rmtree("/d") is False

    monkeypatch.setitem(sys.modules, "google.cloud", None)
    with pytest.raises(ImportError, match="pip install google-cloud-storage"):
        GCSStorage(bucket="b").connect()

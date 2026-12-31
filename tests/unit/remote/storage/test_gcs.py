import io

import pytest


def test_download_dir_refuses_traversal(gcs_storage, tmp_path, monkeypatch):
    from google.cloud.storage import Blob

    from jobflow_remote.remote.storage import StorageError

    blob = Blob("proj/d/../../evil.txt", bucket=None)
    client = gcs_storage._get_client()
    monkeypatch.setattr(client, "list_blobs", lambda *args, **kwargs: [blob])
    with pytest.raises(StorageError, match="outside target directory"):
        gcs_storage.download_dir("/d", tmp_path / "dst")


def test_rmtree_ignores_missing_objects(gcs_storage, monkeypatch):
    missing = gcs_storage._get_blob("/d/missing.txt")
    monkeypatch.setattr(gcs_storage, "_list_blobs", lambda path: [missing])
    assert gcs_storage.rmtree("/d", raise_on_error=True)


def test_rmtree_continues_after_refused_object(gcs_storage, monkeypatch):
    from google.api_core.exceptions import Forbidden
    from google.cloud.storage import Bucket

    from jobflow_remote.remote.storage import StorageError

    delete_blob = Bucket.delete_blob

    def refuse_first(self, name, **kwargs):
        if name.endswith("a.txt"):
            raise Forbidden("FAKE ERROR")
        delete_blob(self, name, **kwargs)

    for name in ("a.txt", "b.txt"):
        gcs_storage.put(io.BytesIO(b"x"), f"/d/{name}")
    monkeypatch.setattr(Bucket, "delete_blob", refuse_first)
    with pytest.raises(StorageError, match="FAKE ERROR"):
        gcs_storage.rmtree("/d", raise_on_error=True)
    assert gcs_storage.listdir("/d") == ["a.txt"]


def test_errors(gcs_storage, tmp_path, monkeypatch):
    import sys

    from google.api_core.exceptions import Forbidden
    from google.cloud.storage import Blob, Bucket

    from jobflow_remote.remote.storage import GCSStorage, StorageError

    assert gcs_storage.test() is None
    missing = GCSStorage(bucket="missing")
    assert "Error accessing Google Cloud Storage bucket 'missing'" in missing.test()

    def raise_forbidden(*args, **kwargs):
        raise Forbidden("FAKE ERROR")

    gcs_storage.put(io.BytesIO(b"x"), "/d/a.txt")
    for name in ("upload_from_file", "download_to_filename", "exists"):
        monkeypatch.setattr(Blob, name, raise_forbidden)
    monkeypatch.setattr(Bucket, "delete_blob", raise_forbidden)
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

from __future__ import annotations

import logging
import os
import traceback
from pathlib import Path
from typing import IO, Any

from jobflow_remote.remote.storage.base import (
    BaseCloudStorage,
    StorageError,
    normalize_path,
)

try:
    from google.api_core.exceptions import GoogleAPIError, NotFound
    from google.auth.exceptions import GoogleAuthError
    from google.cloud.storage.exceptions import DataCorruption
    from requests.exceptions import RequestException  # type: ignore[import-untyped]

    _GCS_ERRORS: tuple[type[Exception], ...] = (
        DataCorruption,
        GoogleAPIError,
        GoogleAuthError,
        RequestException,
    )
except ModuleNotFoundError:
    _GCS_ERRORS = ()

logger = logging.getLogger(__name__)


class GCSStorage(BaseCloudStorage):
    """Google Cloud Storage implementation of :class:`BaseCloudStorage`.

    The client uses the Application Default Credentials, see
    :class:`~qtoolkit.api.gcp_batch.GCPBatchIO`.

    Parameters
    ----------
    bucket
        Name of the bucket.
    prefix
        Optional prefix prepended to all the paths. The separator is always ``/``.
    project_id
        ID of the Google Cloud project (falls back to the project of the environment
        if ``None``).
    """

    def __init__(
        self, bucket: str, prefix: str = "", project_id: str | None = None
    ) -> None:
        if not bucket.strip():
            raise ValueError("bucket must not be empty.")
        self.bucket = bucket.strip()
        self.prefix = normalize_path(prefix or "")
        self.project_id = project_id
        self._client: Any = None

    def _get_client(self) -> Any:
        """Return the Google Cloud Storage client, created on the first call."""
        if self._client is None:
            try:
                from google.cloud import storage
            except ImportError as exc:
                msg = (
                    "GCSStorage needs google-cloud-storage. Install it with "
                    "'pip install google-cloud-storage'."
                )
                raise ImportError(msg) from exc
            try:
                self._client = storage.Client(project=self.project_id)
            except (OSError, *_GCS_ERRORS) as exc:  # type: ignore[misc]
                # An OSError is raised if there is no project in the environment.
                raise StorageError(
                    f"Failed to create the Google Cloud Storage client: {exc}"
                ) from exc
        return self._client

    def _to_key(self, path: str | Path) -> str:
        """Return the name of the object of ``path``."""
        return normalize_path(f"{self.prefix}/{path}")

    def _get_blob(self, path: str | Path) -> Any:
        """Return the object of a file, whose ``path`` cannot be empty."""
        if not normalize_path(path):
            raise ValueError("The path of a file in the storage must not be empty.")
        return self._get_client().bucket(self.bucket).blob(self._to_key(path))

    def _list_blobs(self, path: str | Path, **kwargs) -> Any:
        """Return an iterator over the objects in the folder ``path``."""
        key = self._to_key(path)
        return self._get_client().list_blobs(
            self.bucket, prefix=f"{key}/" if key else None, **kwargs
        )

    def get_uri(self, path: str | Path) -> str:
        key = self._to_key(path)
        if key:
            return f"gs://{self.bucket}/{key}"
        return f"gs://{self.bucket}"

    def connect(self) -> None:
        self._get_client()

    def close(self) -> bool:
        self._client = None
        return True

    @property
    def is_connected(self) -> bool:
        return self._client is not None

    def put(self, src: str | Path | IO[bytes], dst: str | Path) -> None:
        blob = self._get_blob(dst)
        try:
            if isinstance(src, str | Path):
                blob.upload_from_filename(str(src))
            else:
                blob.upload_from_file(src, rewind=True)
        except _GCS_ERRORS as exc:
            raise StorageError(
                f"Failed to upload to {self.get_uri(dst)}: {exc}"
            ) from exc

    def get(self, src: str | Path, dst: str | Path | IO[bytes]) -> None:
        blob = self._get_blob(src)
        try:
            if isinstance(dst, str | Path):
                Path(dst).parent.mkdir(parents=True, exist_ok=True)
                blob.download_to_filename(str(dst))
            else:
                blob.download_to_file(dst)
        except NotFound as exc:
            raise FileNotFoundError(
                f"Google Cloud Storage object {self.get_uri(src)} does not exist."
            ) from exc
        except _GCS_ERRORS as exc:
            raise StorageError(
                f"Failed to download {self.get_uri(src)}: {exc}"
            ) from exc

    def exists(self, path: str | Path) -> bool:
        try:
            if normalize_path(path) and self._get_blob(path).exists():
                return True
            return any(True for _ in self._list_blobs(path, max_results=1))
        except _GCS_ERRORS as exc:
            raise StorageError(f"Failed to check {self.get_uri(path)}: {exc}") from exc

    def listdir(self, path: str | Path) -> list[str]:
        try:
            blobs = self._list_blobs(path, delimiter="/")
            names = [blob.name.rsplit("/", 1)[-1] for blob in blobs]
            # The folders are available after the iteration.
            names += [
                prefix.rstrip("/").rsplit("/", 1)[-1] for prefix in blobs.prefixes
            ]
        except _GCS_ERRORS as exc:
            raise StorageError(f"Failed to list {self.get_uri(path)}: {exc}") from exc
        return [name for name in dict.fromkeys(names) if name]

    def remove(self, path: str | Path) -> None:
        blob = self._get_blob(path)
        try:
            blob.delete()
        except NotFound:
            pass
        except _GCS_ERRORS as exc:
            raise StorageError(f"Failed to delete {self.get_uri(path)}: {exc}") from exc

    def rmtree(self, path: str | Path, raise_on_error: bool = False) -> bool:
        if not normalize_path(path):
            msg = "Cannot delete the root of the storage (the bucket or the storage prefix)."
            if raise_on_error:
                raise ValueError(msg)
            logger.error(msg)
            return False
        try:
            for blob in list(self._list_blobs(path)):
                blob.delete()
        except _GCS_ERRORS as exc:
            msg = f"Failed to delete {self.get_uri(path)}: {exc}"
            if raise_on_error:
                raise StorageError(msg) from exc
            logger.warning(msg)
            return False
        return True

    def upload_dir(
        self,
        local_dir: str | Path,
        remote_dir: str | Path,
        skip_files: set[str] | None = None,
    ) -> None:
        base_local = Path(local_dir).resolve()
        if not base_local.is_dir():
            raise FileNotFoundError(f"Local directory does not exist: {base_local}")
        for root, _dirs, files in os.walk(base_local):
            for fname in files:
                fpath = Path(root) / fname
                rel = fpath.relative_to(base_local).as_posix()
                # Skip broken symlinks and special files (sockets/FIFOs).
                if fpath.is_file() and rel not in (skip_files or ()):
                    self.put(fpath, f"{remote_dir}/{rel}")

    def download_dir(self, remote_dir: str | Path, local_dir: str | Path) -> None:
        base_local = Path(local_dir).resolve()
        base_local.mkdir(parents=True, exist_ok=True)
        base_key = self._to_key(remote_dir)
        try:
            for blob in self._list_blobs(remote_dir):
                if blob.name.endswith("/"):
                    continue
                rel = blob.name[len(base_key) :].lstrip("/")
                target = (base_local / rel).resolve()
                if base_local not in target.parents:
                    raise StorageError(
                        f"Refusing to write object '{blob.name}' outside target directory '{base_local}'."
                    )
                target.parent.mkdir(parents=True, exist_ok=True)
                blob.download_to_filename(str(target))
        except _GCS_ERRORS as exc:
            raise StorageError(
                f"Failed to download {self.get_uri(remote_dir)} to {base_local}: {exc}"
            ) from exc

    def test(self) -> str | None:
        try:
            # It needs only the permissions to use the objects of the bucket.
            any(True for _ in self._get_client().list_blobs(self.bucket, max_results=1))
        except Exception:
            return f"Error accessing Google Cloud Storage bucket '{self.bucket}':\n{traceback.format_exc()}"
        return None

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, GCSStorage):
            return False
        return (
            self.bucket == other.bucket
            and self.prefix == other.prefix
            and self.project_id == other.project_id
        )

    def __hash__(self) -> int:
        return hash((self.bucket, self.prefix, self.project_id))

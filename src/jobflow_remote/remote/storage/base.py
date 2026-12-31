from __future__ import annotations

import abc
import json
import os
from pathlib import Path
from typing import Any

from jobflow_remote.remote.transfer import BaseTransfer


class StorageError(Exception):
    """Exception raised for cloud storage failures."""


def normalize_path(path: str | Path) -> str:
    """Return a path of the storage without empty or ``.`` parts.

    An empty part comes from a leading, a trailing, or a double slash. For example,
    ``/a//b/`` becomes ``a/b``. ``..`` is not allowed.
    """
    parts = [part for part in str(path).split("/") if part not in ("", ".")]
    if ".." in parts:
        raise ValueError(f"Path must not contain '..' segments: '{path}'")
    return "/".join(parts)


class BaseCloudStorage(BaseTransfer):
    """Base class for cloud storage.

    A path in the storage is a POSIX path relative to the root of the storage. A
    leading ``/`` is ignored and ``..`` is not allowed. The path of a file cannot be
    empty.

    The errors of the package of the cloud provider are raised as ``StorageError``.
    The only exception is a missing file in ``get``, which raises a
    ``FileNotFoundError``.
    """

    # The scheme of the storage URI, e.g. "s3".
    uri_scheme: str

    def __init__(self, bucket: str, prefix: str = "") -> None:
        if not bucket.strip():
            raise ValueError("bucket must not be empty.")
        self.bucket = bucket.strip()
        self.prefix = normalize_path(prefix or "")
        self._client: Any = None

    @abc.abstractmethod
    def _create_client(self) -> Any:
        """Create the client of the cloud provider."""

    def _get_client(self) -> Any:
        """Return the client of the cloud provider, created on the first call."""
        if self._client is None:
            self._client = self._create_client()
        return self._client

    def _to_key(self, path: str | Path) -> str:
        """Return the key of ``path`` in the bucket."""
        return normalize_path(f"{self.prefix}/{path}")

    def _to_file_key(self, path: str | Path) -> str:
        """Return the key of a file, whose ``path`` cannot be empty."""
        if not normalize_path(path):
            raise ValueError("The path of a file in the storage must not be empty.")
        return self._to_key(path)

    def get_uri(self, path: str | Path) -> str:
        """Return the storage URI (e.g. ``s3://bucket/key``) for ``path``.

        It is printed in the CLI, so it must not contain credentials.
        """
        return f"{self.uri_scheme}://{self.bucket}/{self._to_key(path)}".rstrip("/")

    def connect(self) -> None:
        self._get_client()

    def close(self) -> bool:
        self._client = None
        return True

    @property
    def is_connected(self) -> bool:
        return self._client is not None

    def mkdir(
        self, directory: str | Path, recursive: bool = True, exist_ok: bool = True
    ) -> bool:
        """Return True. Cloud storage has no folders, so nothing is created."""
        return True

    def upload_dir(
        self,
        local_dir: str | Path,
        remote_dir: str | Path,
        skip_files: set[str] | None = None,
    ) -> None:
        """Upload all files in ``local_dir`` to ``remote_dir``, except links and the relative paths in ``skip_files``."""
        base_local = Path(local_dir).resolve()
        if not base_local.is_dir():
            raise FileNotFoundError(f"Local directory does not exist: {base_local}")
        for root, _dirs, files in os.walk(base_local):
            for fname in files:
                fpath = Path(root) / fname
                rel = fpath.relative_to(base_local).as_posix()
                # Skip symlinks, which can point to large files of other jobs,
                # and special files (sockets/FIFOs).
                if fpath.is_symlink() or not fpath.is_file():
                    continue
                if rel not in (skip_files or ()):
                    self.put(fpath, f"{remote_dir}/{rel}")

    @abc.abstractmethod
    def download_dir(self, remote_dir: str | Path, local_dir: str | Path) -> None:
        """Download all files under ``remote_dir`` into ``local_dir``."""

    def as_container_dict(self) -> dict:
        """Return the serialized storage passed to ``jf execution run-cloud``.

        It is visible in the job description of the scheduler, so it must not
        contain credentials.
        """
        return self.as_dict()

    def __eq__(self, other: object) -> bool:
        return isinstance(other, type(self)) and self.as_dict() == other.as_dict()

    def __hash__(self) -> int:
        return hash(json.dumps(self.as_dict(), sort_keys=True))

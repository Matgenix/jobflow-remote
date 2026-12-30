from __future__ import annotations

import abc
from typing import TYPE_CHECKING

from jobflow_remote.remote.transfer import BaseTransfer

if TYPE_CHECKING:
    from pathlib import Path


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

    def mkdir(
        self, directory: str | Path, recursive: bool = True, exist_ok: bool = True
    ) -> bool:
        """Return True. Cloud storage has no folders, so nothing is created."""
        return True

    @abc.abstractmethod
    def upload_dir(
        self,
        local_dir: str | Path,
        remote_dir: str | Path,
        skip_files: set[str] | None = None,
    ) -> None:
        """Upload all files in ``local_dir`` to ``remote_dir``, except links and the relative paths in ``skip_files``."""

    @abc.abstractmethod
    def download_dir(self, remote_dir: str | Path, local_dir: str | Path) -> None:
        """Download all files under ``remote_dir`` into ``local_dir``."""

    @abc.abstractmethod
    def get_uri(self, path: str | Path) -> str:
        """Return the storage URI (e.g. ``s3://bucket/key``) for ``path``.

        It is printed in the CLI, so it must not contain credentials.
        """

    def as_container_dict(self) -> dict:
        """Return the serialized storage passed to ``jf execution run-cloud``.

        It is visible in the job description of the scheduler, so it must not
        contain credentials.
        """
        return self.as_dict()

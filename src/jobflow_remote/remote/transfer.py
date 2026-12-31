from __future__ import annotations

import abc
from typing import TYPE_CHECKING

from monty.json import MSONable

if TYPE_CHECKING:
    from pathlib import Path


class BaseTransfer(MSONable, abc.ABC):
    """Base class for the hosts and cloud storages that handle the files of a worker."""

    @abc.abstractmethod
    def connect(self) -> None:
        """Open the connection."""

    @abc.abstractmethod
    def close(self) -> bool:
        """Close the connection. Return True if it was closed without errors."""

    @property
    @abc.abstractmethod
    def is_connected(self) -> bool:
        """True if the connection is open."""

    @property
    def interactive_login(self) -> bool:
        """
        True if the host requires interactive actions upon login.
        False by default. Subclasses should override the method to customize the value.
        """
        return False

    @abc.abstractmethod
    def test(self) -> str | None:
        """Return None if the connection works, otherwise an error message."""

    @abc.abstractmethod
    def mkdir(
        self, directory: str | Path, recursive: bool = True, exist_ok: bool = True
    ) -> bool:
        """Create a directory. Return False if it could not be created."""

    @abc.abstractmethod
    def put(self, src, dst) -> None:
        """
        Copy a local file to the worker.

        Parameters
        ----------
        src
            The path of the local file or a file-like object.
        dst
            The path of the file on the worker.
        """

    @abc.abstractmethod
    def get(self, src, dst) -> None:
        """
        Copy a file of the worker to a local file.

        Raises a FileNotFoundError if ``src`` does not exist.

        Parameters
        ----------
        src
            The path of the file on the worker.
        dst
            The path of the local file or a file-like object.
        """

    @abc.abstractmethod
    def exists(self, path: str | Path) -> bool:
        """
        Test whether a path exists.

        Parameters
        ----------
        path
            The path to check whether it exists.
        Returns
        -------
        bool
            True if the path exists
        """

    @abc.abstractmethod
    def listdir(self, path: str | Path) -> list[str]:
        """Return the names of the files and folders in ``path``."""

    @abc.abstractmethod
    def remove(self, path: str | Path) -> None:
        """Remove a single file. Nothing happens if the file does not exist."""

    @abc.abstractmethod
    def rmtree(self, path: str | Path, raise_on_error: bool = False) -> bool:
        """Recursively delete a directory tree.

        Parameters
        ----------
        path : str or Path
            The path to the directory tree to be removed.

        raise_on_error : bool
            If set to `False` (default), errors will be ignored, and the method will
            attempt to continue removing remaining files and directories.
            Otherwise, any errors encountered during the removal process
            will raise an exception.

        Returns
        -------
        bool
            True if the directory tree was successfully removed, False otherwise.
        """

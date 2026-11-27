from __future__ import annotations

import os
import shutil
import subprocess
import warnings
from pathlib import Path

from monty.os import cd

from jobflow_remote.remote.host.base import BaseHost


class LocalHost(BaseHost):
    def __init__(self, timeout_execute: int = None, sanitize: bool = False) -> None:
        self.timeout_execute = timeout_execute
        super().__init__(sanitize=sanitize)

    def __eq__(self, other):
        return isinstance(other, LocalHost)

    def __hash__(self):
        return hash(LocalHost)

    def execute(
        self,
        command: str | list[str],
        workdir: str | Path | None = None,
        timeout: int | None = None,
    ):
        """Execute the given command on the host.

        Note that the command is executed with shell=True, so commands can
        be exposed to command injection. Consider whether to escape part of
        the input if it comes from external users.

        Parameters
        ----------
        command: str or list of str
            Command to execute, as a str or list of str
        workdir: str or None
            path where the command will be executed.
        timeout
            Timeout for the execution of the commands.

        Returns
        -------
        stdout : str
            Standard output of the command
        stderr : str
            Standard error of the command
        exit_code : int
            Exit code of the command.
        """
        if isinstance(command, list | tuple):
            command = " ".join(command)
        command = self.sanitize_command(command)
        workdir = str(workdir) if workdir else Path.cwd()
        timeout = timeout or self.timeout_execute
        with cd(workdir):
            proc = subprocess.run(
                command, capture_output=True, shell=True, timeout=timeout, check=False
            )
        stdout = self.sanitize_output(proc.stdout.decode())
        stderr = self.sanitize_output(proc.stderr.decode())
        return stdout, stderr, proc.returncode

    def mkdir(
        self, directory: str | Path, recursive: bool = True, exist_ok: bool = True
    ) -> bool:
        try:
            Path(directory).mkdir(parents=recursive, exist_ok=exist_ok)
        except OSError:
            return False
        return True

    def write_text_file(self, filepath, content) -> None:
        Path(filepath).write_text(content)

    def read_text_file(self, filepath) -> str:
        return Path(filepath).read_text()

    def connect(self) -> None:
        pass

    def close(self) -> bool:
        return True

    @property
    def is_connected(self) -> bool:
        return True

    def put(self, src, dst) -> None:
        is_file_like = hasattr(src, "read") and callable(src.read)

        src_base = getattr(src, "name", None) if is_file_like else os.path.basename(src)

        if Path(dst).is_dir():
            if src_base:
                dst = Path(dst, src_base)
            elif is_file_like:
                raise ValueError(
                    "could not determine the file name and dst is a folder"
                )

        if is_file_like:
            with open(dst, "wb") as f:
                f.write(src.read())
        else:
            self.copy(src, dst)

    def get(self, src, dst) -> None:
        is_file_like = hasattr(dst, "write") and callable(dst.write)

        if is_file_like:
            with open(src, "rb") as f:
                dst.write(f.read())
        else:
            self.copy(src, dst)

    def copy(self, src, dst) -> None:
        shutil.copy(src, dst)

    def move(self, src, dst) -> None:
        shutil.move(src, dst)

    def listdir(self, path: str | Path) -> list[str]:
        try:
            return os.listdir(path)
        except FileNotFoundError:
            return []

    def remove(self, path: str | Path) -> None:
        Path(path).unlink(missing_ok=True)

    def rmtree(self, path: str | Path, raise_on_error: bool = False) -> bool:
        """Recursively delete a directory tree on a local host.

        It is intended to remove an entire directory tree, including all files
        and subdirectories, on this local host.

        Parameters
        ----------
        path : str or Path
            The path to the directory tree to be removed.

        raise_on_error : bool
            In both cases the method continues past the errors, removing all the
            files and directories that it can. If set to `False` (default), each
            error emits a warning. Otherwise, a RuntimeError listing the errors
            is raised at the end.

        Returns
        -------
        bool
            True if the directory tree was successfully removed, False otherwise.
        """
        errors: list[str] = []

        def onerror(func, dir_path, err):
            errors.append(f"{dir_path}: {err[1]}")
            if not raise_on_error:
                warnings.warn(
                    f"Error while deleting folder {path}: {err[1]}", stacklevel=2
                )

        shutil.rmtree(path, onerror=onerror)

        if errors and raise_on_error:
            raise RuntimeError(
                f"Error while deleting folder {path}: {'; '.join(errors)}"
            )
        return not errors

    def shell(self, pre_cmd: str | None = None, shell: str = "bash"):
        """
        Open a connection to the host and starts the selected shell

        Parameters
        ----------
        pre_cmd
            Any command to be executed before starting the shell
        shell
            The name of the shell to start
        """

        from invoke import Context

        cmd = shell
        if pre_cmd:
            cmd = f"{pre_cmd}; {shell}"
        Context().run(cmd, pty=True)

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
        return os.path.exists(path)

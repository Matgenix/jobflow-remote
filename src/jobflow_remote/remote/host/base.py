from __future__ import annotations

import abc
import logging
import re
import traceback
from typing import TYPE_CHECKING

from jobflow_remote.remote.transfer import BaseTransfer

if TYPE_CHECKING:
    from pathlib import Path


logger = logging.getLogger(__name__)

SANITIZE_KEY = r"_-_-_-_-_### JFREMOTE SANITIZE ###_-_-_-_-_"


class BaseHost(BaseTransfer):
    """Base Host class."""

    def __init__(self, sanitize: bool = False):
        """
        Parameters
        ----------
        sanitize
            If True text a string will be prepended and appended to the output
            of the commands, to ease the parsing and avoid failures due to spurious
            text coming from the host shell.
        """
        self.sanitize = sanitize
        self._sanitize_regex: re.Pattern | None = None

    @abc.abstractmethod
    def execute(
        self,
        command: str | list[str],
        workdir: str | Path | None = None,
        timeout: int | None = None,
    ) -> tuple[str, str, int]:
        """Execute the given command on the host.

        Parameters
        ----------
        command: str or list of str
            Command to execute, as a str or list of str
        workdir: str or None
            path where the command will be executed.
        timeout
            Timeout for the execution of the commands.
        """
        raise NotImplementedError

    @abc.abstractmethod
    def write_text_file(self, filepath, content):
        """Write content to a file on the host."""
        raise NotImplementedError

    @abc.abstractmethod
    def read_text_file(self, filepath) -> str:
        """Read content from a file on the host."""
        raise NotImplementedError

    @abc.abstractmethod
    def copy(self, src, dst):
        raise NotImplementedError

    @abc.abstractmethod
    def move(self, src, dst):
        raise NotImplementedError

    def test(self) -> str | None:
        msg = None
        try:
            cmd = "echo 'test'"
            stdout, stderr, returncode = self.execute(cmd)
            if returncode != 0:
                msg = f"Command was executed but return code was different from zero.\nstdoud: {stdout}\nstderr: {stderr}"
            elif stdout.strip() != "test" or stderr.strip() != "":
                msg = (
                    "Command was executed but the output is not the expected one (i.e. a single 'test' "
                    f"string in both stdout and stderr).\nstdoud: {stdout}\nstderr: {stderr}"
                )
                if not self.sanitize:
                    msg += (
                        "\nIf the output contains additional text the problem may be solved by setting "
                        "the 'sanitize_command' option to True in the project configuration."
                    )

        except Exception:
            exc = traceback.format_exc()
            msg = f"Error while executing command:\n {exc}"

        return msg

    @abc.abstractmethod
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
        raise NotImplementedError

    @property
    def sanitize_regex(self) -> re.Pattern:
        """
        Regular expression to sanitize sensitive info in command outputs.
        """
        if not self._sanitize_regex:
            escaped_key = re.escape(SANITIZE_KEY)
            # Optionally match the newline that comes from the "echo" command.
            # The -n option for echo to suppress the newline seems to not be
            # supported on all systems
            self._sanitize_regex = re.compile(
                f"{escaped_key}\r?\n?(.*?)(?:{escaped_key}\r?\n?|$)", re.DOTALL
            )

        return self._sanitize_regex

    def sanitize_command(self, cmd: str) -> str:
        """
        Sanitizes a command by adding a prefix and suffix to the command string if
        sanitization is enabled.
        The prefix and suffix are the same and are used to mark the parts of the output
        that should be sanitized. The prefix and suffix are defined by `SANITIZE_KEY`.

        Parameters
        ----------
        cmd
            The command string to be sanitized

        Returns
        -------
        str
            The sanitized command string
        """
        if self.sanitize:
            echo_cmd = f'echo "{SANITIZE_KEY}" | tee /dev/stderr'
            cmd = f"{echo_cmd};{cmd};{echo_cmd}"
        return cmd

    def sanitize_output(self, output: str) -> str:
        """
        Sanitizes the output of a command by selecting the section between the
        SANITIZE_KEY strings.
        If the second instance of the key is not found, the part of the output after the key is returned.
        If the key is not present, the entire output is returned.

        Parameters
        ----------
        output
            The output of the command to be sanitized

        Returns
        -------
        str
            The sanitized output
        """
        if self.sanitize:
            match = self.sanitize_regex.search(output)
            if not match:
                logger.warning(
                    f"Even if sanitization was required, there was no match for the output: {output}. Returning the complete output"
                )
                return output
            return match.group(1)
        return output


class HostError(Exception):
    """Base class for the errors related to a host."""


class InteractiveLoginRequiredError(HostError):
    """
    Error raised when connecting to a host that requires an interactive login,
    while interactive logins are not allowed in the current process (the
    ``allow_interactive_login`` setting is False).

    It is raised before opening the connection, so no prompt is shown.
    """

    def __init__(self, message: str, host: str | None = None) -> None:
        """
        Parameters
        ----------
        message
            The error message.
        host
            The name of the host that requires the interactive login.
        """
        super().__init__(message)
        self.host = host


class HostConnectionError(HostError):
    """
    Error raised when the connection to the host of a worker cannot be
    established.

    When raised by ``SharedHosts.get_host``, the original error raised while
    connecting is chained as the ``__cause__`` of this exception.
    """

    def __init__(self, message: str, worker: str | None = None) -> None:
        """
        Parameters
        ----------
        message
            The error message.
        worker
            The name of the worker whose host could not be connected.
        """
        super().__init__(message)
        self.worker = worker

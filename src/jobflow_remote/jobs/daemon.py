from __future__ import annotations

import contextlib
import datetime
import getpass
import logging
import os
import re
import socket
import subprocess
import time
import uuid
from enum import Enum
from pathlib import Path
from string import Template
from typing import TYPE_CHECKING
from xmlrpc.client import Fault

import psutil
from supervisor import childutils, states, xmlrpc
from supervisor.compat import xmlrpclib
from supervisor.options import ClientOptions
from supervisor.states import RUNNING_STATES, STOPPED_STATES, ProcessStates
from supervisor.supervisorctl import Controller, fgthread
from supervisor.xmlrpc import Faults

from jobflow_remote.config import ConfigManager, Project
from jobflow_remote.jobs.jobcontroller import JobController
from jobflow_remote.utils.db import MongoLock, RunnerLockedError

if TYPE_CHECKING:
    from collections.abc import Callable, Generator

logger = logging.getLogger(__name__)

# Prefix of the identifiers assigned to the supervisord processes started by
# jobflow-remote. Distinguishes them from the default identifier ("supervisor")
# of the supervisord processes started by older versions.
DAEMON_IDENTIFIER_PREFIX = "jfr-"


#: The fields of the running runner's information in the DB that tell whether
#: it was started from this machine, by this user, for this project and from
#: this folder. The MAC address is left out on purpose: it may change on the
#: same machine (several network devices, cloud VMs).
RUNNER_IDENTITY_FIELDS: tuple[str, ...] = (
    "hostname",
    "project_name",
    "user",
    "daemon_dir",
)


supervisord_conf_str = """
[unix_http_server]
file=$sock_file

[rpcinterface:supervisor]
supervisor.rpcinterface_factory = supervisor.rpcinterface:make_main_rpcinterface

[supervisord]
logfile=$log_file
logfile_maxbytes=10MB
logfile_backups=5
loglevel=$loglevel
pidfile=$pid_file
nodaemon=$nodaemon
identifier=$identifier

[supervisorctl]
serverurl=unix://$sock_file

[program:runner_daemon]
priority=100
command=jf -p $project runner run -pid -d -log $loglevel $connect_interactive
autostart=true
autorestart=false
numprocs=1
process_name=run_jobflow%(process_num)s
stopwaitsecs=86400
stdout_logfile=$processes_log_dir/%(program_name)s_%(process_num)s.out
stdout_logfile_maxbytes=5MB
stdout_logfile_backups=1
stderr_logfile=$processes_log_dir/%(program_name)s_%(process_num)s.err
stderr_logfile_maxbytes=5MB
stderr_logfile_backups=1
"""


supervisord_conf_str_split = """
[unix_http_server]
file=$sock_file

[rpcinterface:supervisor]
supervisor.rpcinterface_factory = supervisor.rpcinterface:make_main_rpcinterface

[supervisord]
logfile=$log_file
logfile_maxbytes=10MB
logfile_backups=5
loglevel=$loglevel
pidfile=$pid_file
nodaemon=$nodaemon
identifier=$identifier

[supervisorctl]
serverurl=unix://$sock_file

[program:runner_daemon_checkout]
priority=100
command=jf -p $project runner run -pid --checkout -d -log $loglevel $connect_interactive
autostart=true
autorestart=false
numprocs=1
process_name=run_jobflow_checkout
stopwaitsecs=86400
stdout_logfile=$processes_log_dir/%(program_name)s_%(process_num)s.out
stdout_logfile_maxbytes=5MB
stdout_logfile_backups=1
stderr_logfile=$processes_log_dir/%(program_name)s_%(process_num)s.err
stderr_logfile_maxbytes=5MB
stderr_logfile_backups=1

[program:runner_daemon_transfer]
priority=100
command=jf -p $project runner run -pid --transfer -d -log $loglevel $connect_interactive
autostart=true
autorestart=false
numprocs=$num_procs_transfer
process_name=run_jobflow_transfer%(process_num)s
stopwaitsecs=86400
stdout_logfile=$processes_log_dir/%(program_name)s_%(process_num)s.out
stdout_logfile_maxbytes=5MB
stdout_logfile_backups=1
stderr_logfile=$processes_log_dir/%(program_name)s_%(process_num)s.err
stderr_logfile_maxbytes=5MB
stderr_logfile_backups=1

[program:runner_daemon_queue]
priority=100
command=jf -p $project runner run -pid --queue -d -log $loglevel $connect_interactive
autostart=true
autorestart=false
numprocs=1
process_name=run_jobflow_queue
stopwaitsecs=86400
stdout_logfile=$processes_log_dir/%(program_name)s_%(process_num)s.out
stdout_logfile_maxbytes=5MB
stdout_logfile_backups=1
stderr_logfile=$processes_log_dir/%(program_name)s_%(process_num)s.err
stderr_logfile_maxbytes=5MB
stderr_logfile_backups=1

[program:runner_daemon_complete]
priority=100
command=jf -p $project runner run -pid --complete -d -log $loglevel $connect_interactive
autostart=true
autorestart=false
numprocs=$num_procs_complete
process_name=run_jobflow_complete%(process_num)s
stopwaitsecs=86400
stdout_logfile=$processes_log_dir/%(program_name)s_%(process_num)s.out
stdout_logfile_maxbytes=5MB
stdout_logfile_backups=1
stderr_logfile=$processes_log_dir/%(program_name)s_%(process_num)s.err
stderr_logfile_maxbytes=5MB
stderr_logfile_backups=1
"""


class DaemonError(Exception):
    pass


class RunningDaemonError(Exception):
    pass


class DaemonStatus(Enum):
    """
    Possible states of the daemon.
    """

    SHUT_DOWN = "SHUT_DOWN"
    SHUTTING_DOWN = "SHUTTING_DOWN"
    STOPPED = "STOPPED"
    STOPPING = "STOPPING"
    PARTIALLY_RUNNING = "PARTIALLY_RUNNING"
    STARTING = "STARTING"
    RUNNING = "RUNNING"


class DaemonManager:
    """
    A manager for handling the daemonized Runner processes.

    Checks are performed to avoid starting a daemon in two different machines.
    To perform the actions on the daemon process the information about the runner
    in the DB should match with the one of the current machine.

    Each supervisord process is started with a unique identifier, that is stored
    in the DB. If the supervisord process active on the current machine reports
    the identifier stored in the DB, the runner in the DB is the local one, even if
    other information (e.g. the hostname) changed. The identifier is always obtained
    from the running supervisord process and never from the configuration file, that
    may be shared with other machines. If the identifier cannot be obtained the
    information about the current machine is compared with the one in the DB.
    """

    conf_template_single = Template(supervisord_conf_str)
    conf_template_split = Template(supervisord_conf_str_split)

    def __init__(
        self,
        daemon_dir: str | Path,
        log_dir: str | Path,
        project: Project,
        job_controller: JobController | None = None,
    ) -> None:
        """
        Parameters
        ----------
        daemon_dir
            Directory where the supervisord configuration file is written.
        log_dir
            Directory where the supervisord log file is written.
        project
            Project configuration.
        job_controller
            JobController instance, used internally to handle the job queue.
        """
        self.project = project
        self.daemon_dir = Path(daemon_dir).absolute()
        self.log_dir = Path(log_dir).absolute()
        self._job_controller = job_controller

    @classmethod
    def from_project(cls, project: Project) -> DaemonManager:
        """
        Generate a DaemonManager instance from a Project configuration.

        Parameters
        ----------
        project
            Project configuration.

        Returns
        -------
        DaemonManager
            An instance of DaemonManager associated with the project.
        """
        daemon_dir = project.daemon_dir
        log_dir = project.log_dir
        return cls(daemon_dir, log_dir, project)

    @classmethod
    def from_project_name(cls, project_name: str | None = None) -> DaemonManager:
        """
        Generate a DaemonManager instance from a project name.

        Parameters
        ----------
        project_name
            Name of the project to use. If None, the default project will be used.

        Returns
        -------
        DaemonManager
            An instance of DaemonManager associated with the project.
        """
        config_manager = ConfigManager()
        project = config_manager.get_project(project_name)
        return cls.from_project(project)

    @property
    def conf_filepath(self) -> Path:
        """
        Path to the supervisord configuration file.
        """
        return self.daemon_dir / "supervisord.conf"

    @property
    def pid_filepath(self) -> Path:
        """
        Path to the supervisord PID file.
        """
        return self.daemon_dir / "supervisord.pid"

    @property
    def log_filepath(self) -> Path:
        """
        Path to the supervisord log file.
        """
        return self.log_dir / "supervisord.log"

    @property
    def processes_log_dir(self) -> Path:
        """
        Path to the folder containing the stdout and stderr of the daemon processes.
        """
        return self.log_dir / "processes"

    @property
    def sock_filepath(self) -> Path:
        """
        Path to the supervisord socket file.

        This path is used by supervisord to communicate with the client.
        The length of the path is checked to ensure it is not too long for UNIX systems.
        """
        path = self.daemon_dir / "s.sock"
        if len(str(path)) > 97:
            msg = f"socket path {path} is too long for UNIX systems. Set the daemon_dir value "
            "in the project configuration so that the socket path is shorter"
            raise DaemonError(msg)
        return path

    @property
    def job_controller(self) -> JobController:
        """
        JobController instance associated with the project.
        """
        if self._job_controller is None:
            self._job_controller = JobController.from_project(self.project)
        return self._job_controller

    def clean_files(self) -> None:
        """
        Clean up the supervisord PID and socket files.
        """
        self.pid_filepath.unlink(missing_ok=True)
        self.sock_filepath.unlink(missing_ok=True)

    def get_interface(self):
        """
        Return an interface to the supervisord RPC server using the socket file.

        Returns
        -------
        xmlrpc.ServerProxy
            Interface to the supervisord RPC server.
        """
        env = {
            "SUPERVISOR_SERVER_URL": f"unix://{self.sock_filepath!s}",
            "SUPERVISOR_USERNAME": "",
            "SUPERVISOR_PASSWORD": "",
        }
        return childutils.getRPCInterface(env)

    def get_supervisord_pid(self) -> int | None:
        """
        Get the PID of the supervisord process from the PID file.

        If the PID file does not exist or can not be parsed, return None.

        Returns
        -------
        int | None
            PID of the supervisord process.
        """
        pid_fp = self.pid_filepath

        if not pid_fp.is_file():
            return None

        try:
            with open(pid_fp) as f:
                pid = int(f.read().strip())
        except ValueError:
            logger.warning(f"The pid file {pid_fp} could not be parsed")
            return None
        return pid

    def check_supervisord_process(self) -> bool:
        """
        Check if the supervisord process is running and belongs to the same user.

        Returns
        -------
        bool
            True if the supervisord process is running and belongs to the same user, False otherwise.
        """
        pid = self.get_supervisord_pid()

        running = True
        if pid is None:
            running = False

        try:
            process = psutil.Process(pid)

            for cmdline_element in process.cmdline():
                if cmdline_element.endswith("supervisord"):
                    break
            else:
                running = False

            if process.username() != psutil.Process().username():
                logger.warning(
                    f"pid {pid} is running supervisord, but belongs to a different user"
                )
                running = False
        except psutil.NoSuchProcess:
            running = False
        except psutil.AccessDenied:
            # Likely a stale pid file, whose pid now belongs to a process of
            # another user: it cannot be the supervisord of this user.
            logger.warning(
                f"pid {pid} belongs to a process that cannot be accessed, likely of a different user"
            )
            running = False

        # Here it used to delete the pid files in case they existed and running==False.
        # This can cause issues with multiple machines sharing the same home.

        return running

    @staticmethod
    def _generate_daemon_identifier() -> str:
        """
        Generate a new unique identifier for a supervisord process.

        Returns
        -------
        str
            The identifier.
        """
        return f"{DAEMON_IDENTIFIER_PREFIX}{uuid.uuid4()}"

    @staticmethod
    def _is_daemon_identifier(value: str | None) -> bool:
        """
        Check if a value is an identifier assigned by jobflow-remote to a
        supervisord process.

        Parameters
        ----------
        value
            The value to check.

        Returns
        -------
        bool
            True if the value is an identifier generated by jobflow-remote.
        """
        # Only the prefix is checked on purpose, not that the rest is a valid UUID.
        # The prefix is enough to distinguish the identifiers from the default one
        # of supervisord, while the match is decided by the equality with the value
        # in the DB. A stricter check on the format would make older versions
        # discard the identifiers if a future version changes their format, falling
        # back to the comparison of the hostname.
        return (
            isinstance(value, str)
            and value.startswith(DAEMON_IDENTIFIER_PREFIX)
            and len(value) > len(DAEMON_IDENTIFIER_PREFIX)
        )

    def get_daemon_identifier(self) -> str | None:
        """
        Get the identifier of the supervisord process active on the current machine.

        The identifier is requested to the running supervisord process and never
        read from the configuration file. The configuration file may be shared
        with other machines (e.g. login nodes of a cluster sharing the same home),
        while the UNIX socket can only connect to a process on the current machine.

        Returns
        -------
        str | None
            The identifier of the local supervisord process. None if no supervisord
            process is active on the current machine, if the identifier cannot
            be retrieved (e.g. supervisord is shutting down) or if it was not
            assigned by jobflow-remote (e.g. supervisord started with an older
            version).
        """
        try:
            if (
                not self.check_supervisord_process()
                or not self.sock_filepath.is_socket()
            ):
                return None
            identifier = self.get_interface().supervisor.getIdentification()
        except Exception:
            # Any failure means that the identifier cannot be verified.
            logger.debug(
                "Could not retrieve the identifier of the supervisord process",
                exc_info=True,
            )
            return None
        if not self._is_daemon_identifier(identifier):
            return None
        return identifier

    def check_status(self, raise_on_shutdown: bool = True) -> DaemonStatus:
        """
        Get the current status of the daemon based on the state of the supervisord
        process and the running processes.

        Returns
        -------
        DaemonStatus
            Status of the daemon. Can be one of the following:
        """
        process_active = self.check_supervisord_process()

        if not process_active:
            return DaemonStatus.SHUT_DOWN

        if not self.sock_filepath.is_socket():
            raise DaemonError(
                "the supervisord process is alive, but the socket is missing"
            )

        interface = self.get_interface()
        try:
            proc_info = interface.supervisor.getAllProcessInfo()
        except (ConnectionResetError, FileNotFoundError):
            process_active = self.check_supervisord_process()

            if not process_active:
                return DaemonStatus.SHUT_DOWN
            raise

        except Fault as exc:
            # catch this exception as it may be raised if the status is queried while
            # the supervisord process is shutting down. The error is quite cryptic, so
            # replace with one that is clearer. Also see a related issue in supervisord:
            # https://github.com/Supervisor/supervisor/issues/48
            process_active = self.check_supervisord_process()

            if not process_active:
                return DaemonStatus.SHUT_DOWN

            if exc.faultString == "SHUTDOWN_STATE":
                if raise_on_shutdown:
                    raise DaemonError(
                        "The daemon is likely shutting down and the actual state cannot be determined"
                    ) from exc
                return DaemonStatus.SHUTTING_DOWN
            raise
        if not proc_info:
            raise DaemonError(
                "supervisord process is running but no daemon process is present"
            )

        if all(pi.get("state") in RUNNING_STATES for pi in proc_info):
            if any(pi.get("state") == ProcessStates.STARTING for pi in proc_info):
                return DaemonStatus.STARTING
            return DaemonStatus.RUNNING

        if any(pi.get("state") in RUNNING_STATES for pi in proc_info):
            return DaemonStatus.PARTIALLY_RUNNING

        if all(pi.get("state") in STOPPED_STATES for pi in proc_info):
            return DaemonStatus.STOPPED

        if all(
            pi.get("state") in (ProcessStates.STOPPED, ProcessStates.STOPPING)
            for pi in proc_info
        ):
            return DaemonStatus.STOPPING

        raise DaemonError("Could not determine the current status of the daemon")

    def get_processes_info(self) -> dict[str, dict] | None:
        """
        Get the information about the processes of the daemon.

        None if the daemon is not running.

        Returns
        -------
        dict
            A dictionary with the information about the processes.
            The keys are the process names and the values are dictionaries
            with the process information.
        """
        process_active = self.check_supervisord_process()

        if not process_active:
            return None

        pids = {
            "supervisord": {
                "pid": self.get_supervisord_pid(),
                "statename": "RUNNING",
                "state": ProcessStates.RUNNING,
                "group": None,
            }
        }

        if not self.sock_filepath.is_socket():
            raise DaemonError(
                "the supervisord process is alive, but the socket is missing"
            )

        interface = self.get_interface()
        proc_info = interface.supervisor.getAllProcessInfo()
        if not proc_info:
            raise DaemonError(
                "supervisord process is running but no daemon process is present"
            )

        for pi in proc_info:
            name = f"{pi.get('group')}:{pi.get('name')}"
            pids[name] = pi

        return pids

    def write_config(
        self,
        num_procs_transfer: int = 1,
        num_procs_complete: int = 1,
        single: bool = True,
        log_level: str = "info",
        nodaemon: bool = False,
        connect_interactive: bool = False,
        identifier: str | None = None,
    ) -> None:
        """
        Write the configuration file for the daemon.

        If `single` is True, a configuration to execute all the Runner tasks
        in a single process is written. Otherwise, a split configuration is
        written with separate sections for each task of the Runner.

        The file is readable only by the user.

        Parameters
        ----------
        num_procs_transfer : int
            Number of processes to use for the transfer step.
        num_procs_complete : int
            Number of processes to use for the complete step.
        single : bool, optional
            Write a single configuration file instead of a split one.
        log_level : str, optional
            The log level to use for the daemon.
        nodaemon : bool, optional
            Run the daemon in foreground.
        connect_interactive : bool, optional
            Allow the daemon to perform an interactive initial setup.
        identifier : str | None, optional
            The identifier assigned to the supervisord process. If None,
            a new one is generated.
        """
        if identifier is None:
            identifier = self._generate_daemon_identifier()
        template_kwargs = {
            "sock_file": str(self.sock_filepath),
            "pid_file": str(self.pid_filepath),
            "log_file": str(self.log_filepath),
            "processes_log_dir": str(self.processes_log_dir),
            "nodaemon": "true" if nodaemon else "false",
            "identifier": identifier,
            "project": self.project.name,
            "loglevel": log_level,
            "connect_interactive": (
                "--connect-interactive" if connect_interactive else ""
            ),
        }
        if single:
            conf = self.conf_template_single.substitute(**template_kwargs)
        else:
            conf = self.conf_template_split.substitute(
                num_procs_transfer=num_procs_transfer,
                num_procs_complete=num_procs_complete,
                **template_kwargs,
            )
        with open(self.conf_filepath, "w") as f:
            # Restrict the permissions before writing the content.
            os.fchmod(f.fileno(), 0o600)
            f.write(conf)

    def start_supervisord(
        self,
        num_procs_transfer: int = 1,
        num_procs_complete: int = 1,
        single: bool = True,
        log_level: str = "info",
        nodaemon: bool = False,
        connect_interactive: bool = False,
        identifier: str | None = None,
    ) -> str | None:
        """
        Start the supervisord daemon and all the processes.

        Parameters
        ----------
        num_procs_transfer
            Number of processes to use for the transfer step.
        num_procs_complete
            Number of processes to use for the complete step.
        single
            Write a single configuration file instead of a split one.
        log_level
            The log level to use for the daemon.
        nodaemon : bool, optional
            Run the daemon in foreground.
        connect_interactive : bool, optional
            Allow the daemon to perform an interactive initial setup.
        identifier : str | None, optional
            The identifier assigned to the supervisord process. If None,
            a new one is generated.

        Returns
        -------
        str | None
            An error message if the daemon could not be started, otherwise None.
        """
        # supervisord does not create the folders of the processes log files
        # and fails to start if they are missing.
        os.makedirs(self.daemon_dir, exist_ok=True)
        os.makedirs(self.log_dir, exist_ok=True)
        os.makedirs(self.processes_log_dir, exist_ok=True)
        self.write_config(
            num_procs_transfer=num_procs_transfer,
            num_procs_complete=num_procs_complete,
            single=single,
            log_level=log_level,
            nodaemon=nodaemon,
            connect_interactive=connect_interactive,
            identifier=identifier,
        )
        cp = subprocess.run(
            f"supervisord -c {self.conf_filepath!s}",
            shell=True,
            capture_output=True,
            text=True,
            check=False,
        )
        if cp.returncode != 0:
            return f"Error staring the supervisord process. stdout: {cp.stdout}. stderr: {cp.stderr}"

        # TODO check if actually started?

        return None

    def start_processes(self) -> str | None:
        """
        Start all the processes of the daemon when the supervisord processes
        is running but the daemon processes are stopped.

        Returns
        -------
        str | None
            An error message if not all the processes started correctly, otherwise None.
        """
        interface = self.get_interface()
        result = interface.supervisor.startAllProcesses()
        if not result:
            return "No process started"

        failed = [r for r in result if r.get("status") != Faults.SUCCESS]
        if len(failed) == 0:
            return None

        msg = "Not all the daemon processes started correctly. Details: \n"
        for f in failed:
            msg += f"  - {f.get('description')} - {f.get('status')}\n"
        return msg

    def start(
        self,
        num_procs_transfer: int = 1,
        num_procs_complete: int = 1,
        single: bool = True,
        log_level: str = "info",
        raise_on_error: bool = False,
        connect_interactive: bool = False,
    ) -> bool:
        """
        Start the daemon by starting the supervisord process and all the processes of the daemon.

        Parameters
        ----------
        num_procs_transfer
            Number of processes to use for the transfer of jobs.
        num_procs_complete
            Number of processes to use for the completion of jobs.
        single
            If True, the runner will be started with a single process.
        log_level : str
            Log level of the daemon.
        raise_on_error : bool
            If True, raise an exception if an error occurs.
        connect_interactive : bool
            Allow the daemon to perform an interactive initial setup.

        Returns
        -------
        bool
            True if the daemon is started correctly, False otherwise.
        """
        with self.lock_runner_doc() as lock:
            doc = lock.locked_document
            doc_error = self._check_running_runner(doc, raise_on_error=raise_on_error)
            if doc_error:
                logger.error(doc_error)
                return False
            status = self.check_status()
            daemon_identifier = None
            if status == DaemonStatus.RUNNING:
                error = "Daemon process is already running"
            elif status == DaemonStatus.SHUT_DOWN:
                # Generate the identifier here and store it directly in the DB.
                # Supervisord may not be ready to answer right after being started.
                daemon_identifier = self._generate_daemon_identifier()
                error = self.start_supervisord(
                    num_procs_transfer=num_procs_transfer,
                    num_procs_complete=num_procs_complete,
                    single=single,
                    log_level=log_level,
                    connect_interactive=connect_interactive,
                    identifier=daemon_identifier,
                )
            elif status == DaemonStatus.STOPPED:
                # Supervisor sets the processes configuration when the supervisord
                # process is started. In the STOPPED state it is not possible to switch
                # them. Initially the code used to perform a shut_down here before
                # restarting, but this would require handling the lock mechanism in
                # shut_down() and made pointless the concept of STOP.
                # Now the user is warned that the runner restarted with the same
                # old configuration.
                old_config = self.parse_config_file()
                new_config = {
                    "num_procs_transfer": num_procs_transfer,
                    "num_procs_complete": num_procs_complete,
                    "single": single,
                    "log_level": log_level,
                    "connect_interactive": connect_interactive,
                }
                diffs_config = []
                for config_name, config_value in new_config.items():
                    if config_value != old_config.get(config_name):
                        diffs_config.append(config_name)
                if diffs_config:
                    logger.warning(
                        f"Daemon is {DaemonStatus.STOPPED.value}, but the options {', '.join(diffs_config)} "
                        "differ from the values used to activate supervisor. The daemon will start with the initial "
                        "configurations. To change the configuration shut down the daemon and start it again."
                    )
                error = self.start_processes()
                # supervisord is already active and keeps the identifier
                # assigned when it was started.
                daemon_identifier = self.get_daemon_identifier()
            elif status == DaemonStatus.STOPPING:
                error = "Daemon process are stopping. Cannot start."
            else:
                error = f"Daemon status {status} could not be handled"

            if error is not None:
                if raise_on_error:
                    raise DaemonError(error)
                logger.error(error)
                return False
            lock.update_on_release = {
                "$set": {
                    "running_runner": self._get_runner_info(
                        daemon_identifier=daemon_identifier
                    )
                }
            }
            return True

    def stop(
        self,
        wait: bool = False,
        raise_on_error: bool = False,
        enforce_runner_doc: bool = True,
    ) -> bool:
        """
        Stop the daemon.

        Parameters
        ----------
        wait
            If True wait until the daemon has stopped.
        raise_on_error
            Raise an exception if the daemon cannot be stopped.
        enforce_runner_doc
            If False and a daemon is active for this project on the current machine,
            proceed even if the running runner document does not match the local
            machine. The document is cleared only if the hostname is the only
            difference.

        Returns
        -------
        bool
            True if the daemon was stopped successfully, False otherwise.
        """
        with self.lock_runner_doc(allow_missing=True) as lock:
            # The document is allowed to be missing to let users switch off
            # the runner even if the running_runner document is not present.
            # If the document is locked the error will be raised by lock_runner_doc
            status = self.check_status()
            proceed, clear_doc = self._check_runner_doc_on_stop(
                lock.locked_document,
                status=status,
                enforce_runner_doc=enforce_runner_doc,
                raise_on_error=raise_on_error,
            )
            if not proceed:
                return False
            if status in (
                DaemonStatus.STOPPED,
                DaemonStatus.STOPPING,
                DaemonStatus.SHUT_DOWN,
            ):
                if clear_doc:
                    lock.update_on_release = {"$set": {"running_runner": None}}
                logger.info("The runner is not running")
                return False

            if status in (DaemonStatus.RUNNING, DaemonStatus.PARTIALLY_RUNNING):
                interface = self.get_interface()
                if wait:
                    result = interface.supervisor.stopAllProcesses()
                else:
                    result = interface.supervisor.signalAllProcesses(15)

                error = self._verify_call_result(result, "stop", raise_on_error)

                if error is None and clear_doc:
                    lock.update_on_release = {"$set": {"running_runner": None}}
                return error is None

            raise DaemonError(f"Daemon status {status} could not be handled")

    def _verify_call_result(
        self, result, action: str, raise_on_error: bool = False
    ) -> str | None:
        """
        Verify that the result of the XML-RPC call to send a signal to the
        processes completed correctly.

        Parameters
        ----------
        result
            The result of the XML-RPC call.
        action
            The action that was requested.
        raise_on_error
            If True, raise an exception if the result is not correct.

        Returns
        -------
        str | None
            The error message if the operation was not executed correctly, None otherwise.
        """
        error = None
        if not result:
            error = f"The action {action} was not applied to the processes"
        else:
            failed = [r for r in result if r.get("status") != Faults.SUCCESS]
            if failed:
                error = f"The action {action} was not applied to all the processes. Details: \n"
                for f in failed:
                    error += f"  - {f.get('description')} - {f.get('status')}\n"

        if error is not None:
            if raise_on_error:
                raise DaemonError(error)
            logger.error(error)
            return error

        return None

    def kill(
        self,
        raise_on_error: bool = False,
        wait: bool = False,
        enforce_runner_doc: bool = True,
    ) -> bool:
        """
        Kill the processes daemon.

        Parameters
        ----------
        wait
            If True wait until the processes have been killed.
        raise_on_error
            Raise an exception if the processes cannot be killed.
        enforce_runner_doc
            If False and a daemon is active for this project on the current machine,
            proceed even if the running runner document does not match the local
            machine. The document is cleared only if the hostname is the only
            difference.

        Returns
        -------
        bool
            True if the processes were killed successfully, False otherwise.
        """
        with self.lock_runner_doc(allow_missing=True) as lock:
            # The document is allowed to be missing to let users kill the runner
            # even if the running_runner document is not present, as for stop
            # and shut_down.
            # If the daemon is shutting down supervisord may not be able to identify
            # the state. Try proceeding in that case, since we really want to kill
            # the process
            status = None
            try:
                status = self.check_status()
            except DaemonError as e:
                msg = (
                    f"Error while determining the state of the runner: {getattr(e, 'message', str(e))}."
                    f"Proceeding with the kill command."
                )
                logger.warning(msg)
            proceed, clear_doc = self._check_runner_doc_on_stop(
                lock.locked_document,
                status=status,
                enforce_runner_doc=enforce_runner_doc,
                raise_on_error=raise_on_error,
            )
            if not proceed:
                return False

            if status == DaemonStatus.SHUT_DOWN:
                logger.info("supervisord is not running. No process is running")
                lock.update_on_release = {"$set": {"running_runner": None}}
                return True
            if status == DaemonStatus.STOPPED:
                logger.info("Processes are already stopped.")
                if clear_doc:
                    lock.update_on_release = {"$set": {"running_runner": None}}
                return True

            if status in (
                None,
                DaemonStatus.RUNNING,
                DaemonStatus.STOPPING,
                DaemonStatus.PARTIALLY_RUNNING,
            ):
                interface = self.get_interface()
                result = interface.supervisor.signalAllProcesses(9)
                error = self._verify_call_result(result, "kill", raise_on_error)

                if error is None:
                    if clear_doc:
                        lock.update_on_release = {"$set": {"running_runner": None}}
                    if wait:
                        while True:
                            time.sleep(1)
                            try:
                                current_status = self.check_status(
                                    raise_on_shutdown=False
                                )
                            except Exception as exc:
                                if raise_on_error:
                                    raise DaemonError(
                                        "Error while waiting for the daemon to be killed"
                                    ) from exc
                                return False
                            if current_status == DaemonStatus.STOPPED:
                                break
                return error is None

        raise DaemonError(f"Daemon status {status} could not be handled")

    def shut_down(
        self,
        raise_on_error: bool = False,
        wait: bool = False,
        enforce_runner_doc: bool = True,
    ) -> bool:
        """
        Shut down the supervisord process and all the processes of the daemon.

        If all the processes of the local daemon are stopped, supervisord is shut
        down even if the running runner document does not match the local machine,
        since it cannot interfere with the runner in the DB. The document is left
        untouched in that case.

        Parameters
        ----------
        raise_on_error
            If True, raise an exception if an error occurs.
        wait
            If True wait until the daemon has stopped.
        enforce_runner_doc
            If False and a daemon is active for this project on the current machine,
            proceed even if the running runner document does not match the local
            machine. The document is cleared only if the hostname is the only
            difference.

        Returns
        -------
        bool
            True if the daemon is shut down correctly, False otherwise.
        """
        with self.lock_runner_doc(allow_missing=True) as lock:
            # The document is allowed to be missing to let users switch off
            # the runner even if the running_runner document is not present.
            # If the document is locked the error will be raised by lock_runner_doc.
            status = self.check_status()
            proceed, clear_doc = self._check_runner_doc_on_stop(
                lock.locked_document,
                status=status,
                enforce_runner_doc=enforce_runner_doc,
                raise_on_error=raise_on_error,
                allow_stopped_daemon=True,
            )
            if not proceed:
                return False
            if status == DaemonStatus.SHUT_DOWN:
                logger.info("supervisord is already shut down.")
                lock.update_on_release = {"$set": {"running_runner": None}}
                return True
            interface = self.get_interface()
            try:
                interface.supervisor.shutdown()
            except Exception:
                if raise_on_error:
                    raise
                return False
            if wait:
                while True:
                    time.sleep(1)
                    try:
                        current_status = self.check_status(raise_on_shutdown=False)
                    except Exception as exc:
                        if raise_on_error:
                            raise DaemonError(
                                "Error while waiting for the daemon to shut down"
                            ) from exc
                        return False
                    if current_status == DaemonStatus.SHUT_DOWN:
                        break
            if clear_doc:
                lock.update_on_release = {"$set": {"running_runner": None}}
            return True

    def restart(
        self, raise_on_error: bool = False, enforce_runner_doc: bool = True
    ) -> bool:
        """
        Restart the daemon by shutting it down and waiting, then starting it with the same options.

        Since supervisord is started again, the daemon processes will run with the
        environment of the process calling this method.

        Parameters
        ----------
        raise_on_error
            If True, raise an exception if an error occurs.
        enforce_runner_doc
            If False and a daemon is active for this project on the current machine,
            shut it down even if the running runner document does not match the local
            machine. The document is cleared only if the hostname is the only
            difference, otherwise the start will fail and the daemon will remain
            shut down.

        Returns
        -------
        bool
            True if the daemon is restarted correctly, False otherwise.
        """
        # The runner document is required, as in start(): without it the
        # runner would be stopped and then fail to start.
        with self.lock_runner_doc() as lock:
            status = self.check_status()
            proceed, _ = self._check_runner_doc_on_stop(
                lock.locked_document,
                status=status,
                enforce_runner_doc=enforce_runner_doc,
                raise_on_error=raise_on_error,
            )
            if not proceed:
                return False
            if status not in (
                DaemonStatus.RUNNING,
                DaemonStatus.PARTIALLY_RUNNING,
            ):
                logger.warning(f"Status of the runner {status.value}. Cannot restart")
                return False
        shut_down_out = self.shut_down(
            wait=True,
            raise_on_error=raise_on_error,
            enforce_runner_doc=enforce_runner_doc,
        )
        if not shut_down_out:
            logger.warning("Could not shut down the runner")
            return False
        old_config = self.parse_config_file()
        not_started_msg = (
            "The runner has been shut down, but it could not be started again"
        )
        try:
            started = self.start(
                num_procs_transfer=old_config["num_procs_transfer"],
                num_procs_complete=old_config["num_procs_complete"],
                single=old_config["single"],
                log_level=old_config["log_level"],
                raise_on_error=raise_on_error,
                connect_interactive=old_config["connect_interactive"],
            )
        except RunningDaemonError as exc:
            raise RunningDaemonError(f"{not_started_msg}.\n{exc}") from exc
        if not started:
            logger.warning(not_started_msg)
            return False
        # Starting supervisord does not wait for the processes to be running.
        # Wait for them, so that the daemon is running when the method returns.
        try:
            self.wait_start()
        except DaemonError:
            if raise_on_error:
                raise
            logger.warning(
                "The runner processes did not start correctly", exc_info=True
            )
            return False
        return True

    def wait_start(self, timeout: int = 30) -> None:
        """
        Wait for all processes of the daemon to start.

        Parameters
        ----------
        timeout
            Maximum time in seconds to wait for all processes to start.
        """
        time_limit = time.time() + timeout
        while True:
            processes_info = self.get_processes_info()
            # None if supervisord has just been started and the pid file
            # has not been written yet.
            all_started = processes_info is not None
            for name, proc_info in (processes_info or {}).items():
                if proc_info["state"] not in RUNNING_STATES:
                    raise DaemonError(f"Process {name} is not in a running state")
                if proc_info["state"] != ProcessStates.RUNNING:
                    all_started = False
                    break
            if all_started:
                break
            if time.time() > time_limit:
                raise DaemonError(
                    f"The processes did not start within {timeout} seconds"
                )
            time.sleep(2)

    def foreground_processes(
        self,
        processes_names: list | None = None,
        print_function: Callable | None = None,
    ) -> None:
        """
        Attach to the foreground of the processes of the daemon.

        Parameters
        ----------
        processes_names
            Names of the processes to attach to. If None, all processes are
            attached to.
        print_function
            A function to use to print the output of the processes. If None,
            the default print function is used.
        """
        processes_info = self.get_processes_info()
        if processes_names is None:
            processes_names = [pn for pn in processes_info if pn != "supervisord"]

        for name in processes_names:
            if name not in processes_info:
                raise ValueError(
                    f"Process with name {name} is not among the available processes"
                )
            if processes_info[name]["state"] != ProcessStates.RUNNING:
                raise RuntimeError(
                    f"Process {name} is not running. Cannot attach to it."
                )
            self.foreground_process(name, print_function)

    def foreground_process(self, name, print_function: Callable | None = None) -> None:
        """
        Attach to the foreground of one process based on the process name.

        Parameters
        ----------
        name
            Name of the process to attach to.
        print_function
            A function to use to print the output of the process. If None,
            the default print function is used.
        """
        # This is adapted from supervisor.supervisorctl.DefaultControllerPlugin.do_fg
        a = None
        if print_function is None:
            print_function = print
        try:
            ctl = self.get_controller()

            supervisor = ctl.get_supervisor()

            print_function(f"Entering foreground for process {name} (CTRL+C to exit)")

            # this thread takes care of the output/error messages
            a = fgthread(name, ctl)
            a.start()

            # this takes care of the user input
            while True:
                # Always avoid echoing the output. It may not be a password, but since
                # the daemon process cannot control the choice here, it is safer to
                # hide everything
                # inp = raw_input() + '\n'
                inp = getpass.getpass("") + "\n"
                try:
                    supervisor.sendProcessStdin(name, inp)
                except xmlrpclib.Fault as e:
                    if e.faultCode == xmlrpc.Faults.NOT_RUNNING:
                        print_function("Process got killed")
                    else:
                        print_function("ERROR: " + str(e))
                    print_function("Exiting foreground")
                    a.kill()
                    return

                info = supervisor.getProcessInfo(name)
                if info["state"] != states.ProcessStates.RUNNING:
                    print_function("Process got killed")
                    print_function("Exiting foreground")
                    a.kill()
                    return
        except (KeyboardInterrupt, EOFError):
            print_function("Exiting foreground")
            if a:
                a.kill()

    def _get_local_runner_identity(self) -> dict[str, str | None]:
        """
        Get the values of the fields in RUNNER_IDENTITY_FIELDS for this machine.

        Neither the DB nor supervisord are accessed.

        Returns
        -------
        dict
            The local value of each field in RUNNER_IDENTITY_FIELDS.
        """
        return {
            "hostname": socket.gethostname(),
            "project_name": self.project.name,
            "user": getpass.getuser(),
            "daemon_dir": self.project.daemon_dir,
        }

    def get_running_runner_differences(
        self, running_runner: dict, check_identifier: bool = False
    ) -> list[str]:
        """
        Compare the information of a running runner from the DB with this machine.

        The fields in RUNNER_IDENTITY_FIELDS are compared. Unlike
        check_matching_runner, this does not lock the runner document in the DB,
        so it can be called at any time, even while another process holds the lock.

        If check_identifier is True and running_runner contains an identifier
        of a supervisord process, the identifier of the supervisord process
        active on this machine is compared first, as the commands acting on the
        daemon (e.g. stop, kill) do:

        - if they match, the runner is the local one and no difference is
          returned, even if other fields differ (e.g. the hostname changed);
        - if they differ, "daemon_identifier" is the first difference returned,
          followed by those among RUNNER_IDENTITY_FIELDS;
        - if the local identifier cannot be retrieved (e.g. supervisord is not
          active on this machine), only the fields in RUNNER_IDENTITY_FIELDS
          are compared.

        Parameters
        ----------
        running_runner
            The running runner's information, as returned by
            ``JobController.get_running_runner()`` when a runner is recorded
            (i.e. neither None nor "NO_DOCUMENT").
        check_identifier
            If True, also compare the identifier of the supervisord process.
            This contacts the local supervisord process through its socket, if
            present, but never raises if it cannot be reached. If False,
            supervisord is not contacted.

        Returns
        -------
        list[str]
            The fields that differ, among those in RUNNER_IDENTITY_FIELDS and
            in the same order, preceded by "daemon_identifier" if the identifiers
            are compared and differ. A field missing from running_runner counts
            as different. Empty if the runner is recorded for this machine, user,
            project and folder, or for the supervisord process active on this
            machine.
        """
        diffs, _ = self._get_running_runner_differences(
            running_runner, check_identifier=check_identifier
        )
        return diffs

    def _get_running_runner_differences(
        self, running_runner: dict, check_identifier: bool
    ) -> tuple[list[str], str | None]:
        """
        Compare the information of a running runner from the DB with this machine.

        See get_running_runner_differences for the rules of the comparison.

        Parameters
        ----------
        running_runner
            The running runner's information from the DB.
        check_identifier
            If True, also compare the identifier of the supervisord process.

        Returns
        -------
        tuple[list[str], str | None]
            The fields that differ, as returned by get_running_runner_differences,
            and the identifier of the local supervisord process. The identifier is
            None if it was not compared, i.e. if check_identifier is False, if
            running_runner has no identifier, or if the local one cannot be
            retrieved.
        """
        # The identifier of the local supervisord is relevant only if one is in the DB.
        local_identifier = None
        if check_identifier and self._is_daemon_identifier(
            running_runner.get("daemon_identifier")
        ):
            local_identifier = self.get_daemon_identifier()
            if local_identifier == running_runner["daemon_identifier"]:
                return [], local_identifier

        local_data = self._get_local_runner_identity()
        diffs = [
            field
            for field in RUNNER_IDENTITY_FIELDS
            if running_runner.get(field) != local_data[field]
        ]
        # If both identifiers are available and differ, the runner in the DB is not
        # the local one, even if all the other information matches.
        if local_identifier:
            diffs.insert(0, "daemon_identifier")
        return diffs, local_identifier

    def _get_runner_info(self, daemon_identifier: str | None = None) -> dict:
        """
        Generate a dictionary with the information about the runner and
        the system where it is being executed.

        Parameters
        ----------
        daemon_identifier
            The identifier of the supervisord process. Not determined here,
            since supervisord may not be able to provide it yet when the
            runner has just been started.

        Returns
        -------
        dict
            The information about the runner.
        """
        # Note that this approach may give a different MAC address for the
        # same machine, if more than one network device is present (this
        # may also include local virtual machines). Consider replacing this
        # with a more stable choice (e.g. the first one in alphabetical order,
        # excluding virtual interfaces)
        mac_address = None
        found = False
        for addrs in psutil.net_if_addrs().values():
            if found:
                break
            for addr in addrs:
                if (
                    addr.family == psutil.AF_LINK
                    and addr.address != "00:00:00:00:00:00"
                ):
                    mac_address = addr.address
                    found = True
                    break
        return {
            "processes_info": self.get_processes_info(),
            **self._get_local_runner_identity(),
            "mac_address": mac_address,
            "start_time": datetime.datetime.now(datetime.timezone.utc),
            "last_pinged": datetime.datetime.now(datetime.timezone.utc),
            "runner_options": self.project.runner.model_dump(mode="json"),
            "daemon_identifier": daemon_identifier,
        }

    def get_controller(self) -> Controller:
        """
        Return a Supervisor `supervisor.supervisorctl.Controller`
        connected to the supervisord configured in the project.
        """
        options = ClientOptions()
        args = ["-c", self.conf_filepath]
        options.realize(args, doc="")
        return Controller(options)

    @contextlib.contextmanager
    def lock_runner_doc(
        self, allow_missing: bool = False
    ) -> Generator[MongoLock, None, None]:
        """
        Context manager to lock a document in the auxiliary collection that is used to keep
        track of the currently running runner.

        Parameters
        ----------
        allow_missing
            Determine if it is acceptable that the document is not present in the DB.
            If not, raise an error. Mainly present to handle databases that have been
            created with version <=0.1.4.
        """
        db_filter = {"running_runner": {"$exists": True}}
        with self.job_controller.lock_auxiliary(
            filter=db_filter, get_locked_doc=True
        ) as lock:
            doc = lock.locked_document
            if not doc:
                if lock.unavailable_document:
                    raise RunnerLockedError.from_runner_doc(lock.unavailable_document)
                if not allow_missing:
                    raise ValueError(
                        "No daemon runner document.\n"
                        "The auxiliary collection does not contain information about running daemon. "
                        "Your database was likely set up or reset using an old version of Jobflow Remote. "
                        'You can upgrade the database using the command "jf admin upgrade".'
                    )
            yield lock

    def _check_running_runner(
        self, doc: dict, raise_on_error: bool = False
    ) -> str | None:
        """
        Check if the information in the DB about the running runner matches the information about the local machine.

        Parameters
        ----------
        doc
            The document from the DB with the information about the running runner.
        raise_on_error
            If True, raise an error if the information does not match, otherwise return a string with the error message.

        Returns
        -------
        str | None
            If the information matches, return None. Otherwise, return a string with the error message.
        """
        _, error = self._compare_running_runner(doc)

        if error and raise_on_error:
            raise RunningDaemonError(error)
        return error

    def _compare_running_runner(self, doc: dict) -> tuple[list[str], str | None]:
        """
        Compare the information in the DB about the running runner with the information about the local machine.

        If both the DB and the supervisord process active on the current machine
        provide an identifier, the comparison is based on the identifiers: if they
        match the runner in the DB is the local one, regardless of the other
        information (e.g. the hostname may have changed). If they differ, the
        runner in the DB is a different one. Otherwise, the information about the
        current machine is compared with the one in the DB.

        Parameters
        ----------
        doc
            The document from the DB with the information about the running runner.

        Returns
        -------
        tuple[list[str], str | None]
            The list of the fields that do not match and a string with the error
            message. If the information matches, the list is empty and the message is None.
        """
        if not doc["running_runner"]:
            return [], None

        db_data = doc["running_runner"]

        diffs, local_identifier = self._get_running_runner_differences(
            db_data, check_identifier=True
        )

        if not diffs and local_identifier:
            logger.info(
                "The DB reports that there is a running runner and it corresponds "
                "to the supervisord process active on this machine"
            )
            return [], None

        if not diffs:
            logger.info(
                "The DB reports that there is a running runner and it corresponds to this machine"
            )
            return [], None

        local_data = {
            **self._get_local_runner_identity(),
            "daemon_identifier": local_identifier,
        }
        error = "A daemon runner process associated to this database may be already running.\n"
        helper_sentences = {
            "daemon_identifier": "managed by another supervisord process",
            "hostname": "active on another machine",
            "project_name": "associated to another Project",
            "user": "associated to another user",
            "daemon_dir": "using a different project folder",
        }
        for d in diffs:
            error += (
                f"- It seems to be {helper_sentences[d]}: {db_data.get(d)}"
                f" (current {local_data[d]})\n"
            )
        error += (
            f"- It was started at: {db_data['start_time']}\n"
            f"- The last time it pinged the database was: {db_data['last_pinged']}\n"
        )

        return diffs, error

    def _check_runner_doc_on_stop(
        self,
        doc: dict | None,
        status: DaemonStatus | None,
        enforce_runner_doc: bool,
        raise_on_error: bool,
        allow_stopped_daemon: bool = False,
    ) -> tuple[bool, bool]:
        """
        Check the running runner document before stopping, killing or shutting
        down the local daemon.

        If the document does not match the local machine the action is prevented,
        unless the check is not enforced and a local daemon is active. In that case
        the action can proceed, but the document is cleared only if the hostname
        is the only difference (e.g. the hostname of the machine changed while the
        runner was active). Otherwise the document likely refers to another runner
        and is left untouched.

        If `allow_stopped_daemon` is True and the processes of the local daemon are
        all stopped, the action can proceed even if the check is enforced, but a
        document that does not match is left untouched. This allows shutting down
        an idle local supervisord after a runner was started on another machine.

        Parameters
        ----------
        doc
            The locked document from the DB with the information about the running
            runner. None if the document is missing.
        status
            The local status of the daemon. None if it could not be determined.
            In that case the presence of a local daemon is verified by checking
            the supervisord process.
        enforce_runner_doc
            If True, any mismatch in the document prevents the action.
        raise_on_error
            If True, raise a RunningDaemonError if the action is prevented,
            otherwise log the error.
        allow_stopped_daemon
            If True, proceed if the local daemon is in the STOPPED state, even if
            the check is enforced. A document that does not match is left untouched.

        Returns
        -------
        tuple[bool, bool]
            Whether the action should proceed and whether the running runner
            document should be cleared once the action is completed.
        """
        if not doc:
            return True, True

        diffs, doc_error = self._compare_running_runner(doc)
        if not doc_error:
            return True, True

        # A status None means that it could not be determined. This can happen
        # only after the supervisord process has been found (e.g. while shutting
        # down), but verify it explicitly to bypass the check only if a local
        # daemon is active.
        if status is None:
            local_daemon = self.check_supervisord_process()
        else:
            local_daemon = status != DaemonStatus.SHUT_DOWN

        if enforce_runner_doc or not local_daemon:
            # A local supervisord without active processes cannot interfere with
            # the runner in the DB: acting on it is safe, as long as the document
            # is not cleared.
            if allow_stopped_daemon and status == DaemonStatus.STOPPED:
                logger.warning(
                    "The running runner document does not match the local machine. "
                    "The local daemon has no active process and can be shut down, "
                    f"but the document will be left untouched.\n{doc_error}"
                )
                return True, False
            if raise_on_error:
                raise RunningDaemonError(doc_error)
            logger.error(doc_error)
            return False, False

        if diffs == ["hostname"]:
            logger.warning(
                "The running runner document differs from the local machine only "
                "for the hostname. Assuming that the hostname of the machine changed, "
                "the document will be cleared."
            )
            return True, True

        logger.warning(
            "The running runner document does not match the local machine. Proceeding "
            f"with the local daemon, but the document will be left untouched.\n{doc_error}"
        )
        return True, False

    def check_matching_runner(
        self, raise_on_error: bool = False, allow_missing: bool = False
    ) -> str | None:
        """
        Checks if the information stored in the runner document in the auxiliary collection
        matches the current machine.

        Parameters
        ----------
        raise_on_error
            If True and the information does not match, raise an error.
        allow_missing
            If True, return None instead of raising an error if the document is not present.

        Returns
        -------
        str | None
            If the information matches, return None. Otherwise, return a string with the error message.
        """
        with self.lock_runner_doc(allow_missing=allow_missing) as lock:
            doc = lock.locked_document
            if allow_missing and not doc:
                return None
            return self._check_running_runner(doc, raise_on_error=raise_on_error)

    def parse_config_file(self) -> dict:
        """
        Parses a supervisord config file and returns the extracted input variables.
        This includes values for `num_procs_transfer`, `num_procs_complete`, `single`,
        `log_level`, `nodaemon`, and `connect_interactive`.

        The identifier of the supervisord process is deliberately not extracted:
        the file may be shared with other machines, so it should only be obtained
        from the running process (see `get_daemon_identifier`).

        Returns
        -------
        dict
            Dictionary containing the extracted input variables.
        """
        variables = {
            "num_procs_transfer": 1,
            "num_procs_complete": 1,
            "single": False,
            "log_level": "info",
            "nodaemon": False,
            "connect_interactive": False,
        }

        with open(self.conf_filepath) as f:
            content = f.read()

        # Check if this is the 'single' configuration
        if "[program:runner_daemon]" in content:
            variables["single"] = True
        else:
            variables["single"] = False

            # Extract num_procs_transfer and num_procs_complete if they exist in the split configuration.
            # The search is restricted to the corresponding section, since all the
            # program sections define numprocs.
            match_transfer = re.search(
                r"\[program:runner_daemon_transfer\][^[]*numprocs\s*=\s*(\d+)",
                content,
                re.MULTILINE,
            )
            if match_transfer:
                variables["num_procs_transfer"] = int(match_transfer.group(1))

            match_complete = re.search(
                r"\[program:runner_daemon_complete\][^[]*numprocs\s*=\s*(\d+)",
                content,
                re.MULTILINE,
            )
            if match_complete:
                variables["num_procs_complete"] = int(match_complete.group(1))

        # Extract loglevel
        match_loglevel = re.search(r"loglevel\s*=\s*(\w+)", content)
        if match_loglevel:
            variables["log_level"] = match_loglevel.group(1)

        # Extract nodaemon
        match_nodaemon = re.search(r"nodaemon\s*=\s*(\w+)", content)
        if match_nodaemon:
            variables["nodaemon"] = match_nodaemon.group(1) == "true"

        # Extract connect_interactive
        if "--connect-interactive" in content:
            variables["connect_interactive"] = True

        return variables

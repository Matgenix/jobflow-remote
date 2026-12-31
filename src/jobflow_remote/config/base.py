from __future__ import annotations

import abc
import json
import logging
import shlex
import traceback
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, ClassVar, Literal

from jobflow import JobStore
from maggma.stores import MongoStore
from monty.json import MontyDecoder
from pydantic import (
    AliasChoices,
    BaseModel,
    ConfigDict,
    Field,
    ValidationInfo,
    field_validator,
    model_validator,
)
from qtoolkit.core.data_objects import QResources
from qtoolkit.io import BaseSchedulerIO, scheduler_mapping

try:
    from qtoolkit.api import api_scheduler_mapping
    from qtoolkit.api.base import BaseAPISchedulerIO
    from qtoolkit.core.data_objects import BaseQResources
except ImportError:  # pragma: no cover - older qtoolkit releases
    BaseAPISchedulerIO = None
    BaseQResources = QResources
    api_scheduler_mapping = {}

from jobflow_remote.remote.host import BaseHost, LocalHost, RemoteHost
from jobflow_remote.remote.storage import BaseCloudStorage, cloud_storage_mapping
from jobflow_remote.utils.data import store_from_dict

if TYPE_CHECKING:
    from jobflow_remote.remote.transfer import BaseTransfer

DEFAULT_JOBSTORE = {"docs_store": {"type": "MemoryStore"}}


class RunnerOptions(BaseModel):
    """Options to tune the execution of the Runner."""

    delay_checkout: float = Field(
        30,
        description="Delay between subsequent execution of the checkout from database (seconds)",
    )
    delay_check_run_status: float = Field(
        30,
        description="Delay between subsequent execution of the checking the status of "
        "jobs that are submitted to the scheduler (seconds)",
    )
    delay_advance_status: float = Field(
        30,
        description="Delay between subsequent advancement of the job's remote state (seconds)",
    )
    delay_refresh_limited: float = Field(
        600,
        description="Delay between subsequent refresh from the DB of the number of submitted "
        "and running jobs (seconds). Only used if a worker with max_jobs is present",
    )
    delay_update_batch: float = Field(
        60,
        description="Delay between subsequent refresh from the DB of the number of submitted "
        "and running jobs (seconds). Only used if a batch worker is present",
    )
    delay_ping_db: float = Field(
        3600,
        description="Delay between subsequent pings to the running runner document.",
    )
    lock_timeout: float | None = Field(
        86400,
        description="Time to consider the lock on a document expired and can be overridden (seconds)",
    )
    delete_tmp_folder: bool = Field(
        default=True,
        description="Whether to delete the local temporary folder after a job has completed",
    )
    max_step_attempts: int = Field(
        3,
        description="Maximum number of attempt performed before failing an "
        "advancement of a remote state",
    )
    delta_retry: tuple[float, ...] = Field(
        (30, 300, 1200),
        description="List of increasing delay between subsequent attempts when the "
        "advancement of a remote step fails",
    )

    def get_delta_retry(self, step_attempts: int) -> float:
        """
        The time to wait before retrying a failed advancement of the remote state,
        based on the number of attempts.

        If exceeding the size of the list delta_retry, the last value is returned.

        Parameters
        ----------
        step_attempts
            The number of attempts advancing a remote state.

        Returns
        -------
            The delay in seconds.
        """
        ind = min(step_attempts, len(self.delta_retry)) - 1
        return self.delta_retry[ind]

    model_config = ConfigDict(extra="forbid")


class LogLevel(str, Enum):
    """Enumeration of logging level."""

    ERROR = "error"
    WARN = "warn"
    INFO = "info"
    DEBUG = "debug"

    def to_logging(self) -> int:
        """
        Helper converter to python logging values.

        Returns
        -------
        The int corresponding to python logging value
        """
        return {
            LogLevel.ERROR: logging.ERROR,
            LogLevel.WARN: logging.WARNING,
            LogLevel.INFO: logging.INFO,
            LogLevel.DEBUG: logging.DEBUG,
        }[self]


class BatchConfig(BaseModel):
    """
    Configuration for execution of batch jobs.

    Allows to execute multiple Jobs in a single process executed on the
    worker (e.g. SLURM job).
    """

    jobs_handle_dir: Path = Field(
        description="Absolute path to a folder that will be used to store information to share with the jobs being executed"
    )
    work_dir: Path = Field(
        description="Absolute path to a folder where the batch jobs will be executed. This refers to the jobs submitted"
        "to the queue. Jobflow's Job will still be executed in the standard folders."
    )
    max_jobs_per_batch: int | None = Field(
        None, description="Maximum number of jobs executed in a single batch process"
    )
    max_wait: float | None = Field(
        60,
        description="Maximum time to wait before stopping if no new jobs are available to run (seconds)",
    )
    max_time: float | None = Field(
        None,
        description="Maximum time after which a job will not start more jobs (seconds). To help avoid hitting the walltime",
    )
    parallel_jobs: int | None = Field(
        None, description="Number of jobs executed in parallel in the same process"
    )
    sleep_time: float | None = Field(
        None,
        description="Sleep time when no submitted job is available to run before checking again (seconds)",
    )
    model_config = ConfigDict(extra="forbid")


class WorkerBase(BaseModel):
    """Base class defining the common field for the different types of Worker."""

    _resources_cls: ClassVar[Any] = BaseQResources

    type: str = Field(
        description="The discriminator field to determine the worker type"
    )

    resources: dict | None = Field(
        None,
        description="A dictionary defining the default resources requested to the "
        "scheduler. Used to fill in the QToolKit template",
    )
    pre_run: str | None = Field(
        None,
        description="String with commands that will be executed before the execution of the Job",
    )
    post_run: str | None = Field(
        None,
        description="String with commands that will be executed after the execution of the Job",
    )
    execution_cmd: str | None = Field(
        None,
        description="String with commands to execute the Job on the worker. By default will be "
        "set to `jf -fe execution run {}`. The `{}` part will be used to insert the path to "
        "the execution directory and it is mandatory. Change only for specific needs (e.g. the"
        "jf command needs to be executed in a container).",
    )
    max_jobs: int | None = Field(
        None,
        description="The maximum number of jobs that can be submitted to the queue.",
        ge=0,
    )
    delay_download: int | None = Field(
        default=None,
        description="Amount of seconds to wait to start the download after the Runner marked a Job "
        "as RUN_FINISHED. To account for delays in the writing of the file on the worker file system"
        " (e.g. NFS).",
    )
    model_config = ConfigDict(extra="forbid")

    @classmethod
    def _validate_scheduler_type(
        cls,
        scheduler_type: str | dict,
        mapping: dict,
        expected_cls: Any,
        label: str,
    ) -> str | dict:
        if isinstance(scheduler_type, str) and scheduler_type not in mapping:
            raise ValueError(f"Unknown {label} type {scheduler_type}")
        if isinstance(scheduler_type, dict):
            try:
                sched = MontyDecoder().process_decoded(scheduler_type)
            except Exception as exc:
                raise ValueError(f"Invalid serialized MSONable object: {exc}") from exc
            if not isinstance(sched, expected_cls):
                raise ValueError(  # noqa: TRY004
                    f"The scheduler_type should either be a str or an as_dict of a "
                    f"subclass of {expected_cls.__name__}"
                )
        return scheduler_type

    @field_validator("execution_cmd")
    @classmethod
    def check_execution_cmd(cls, v) -> str | None:
        if v is not None and "{}" not in v:
            raise ValueError(
                "`execution_cmd` must contain a '{}' part to allow setting "
                "the execution folder at runtime"
            )
        return v

    @field_validator("resources")
    @classmethod
    def check_resources(cls, v) -> dict | None:
        """Check that serialized resources have a class that the worker type accepts."""
        if v:
            try:
                resources = MontyDecoder().process_decoded(v)
            except Exception as exc:
                raise ValueError(f"Invalid serialized `resources`: {exc}") from exc
            if not isinstance(resources, dict | cls._resources_cls):
                raise ValueError(
                    f"`resources` must be a dict or a serialized {cls._resources_cls.__name__}"
                )
        return v

    def get_resources(self) -> dict | BaseQResources | None:
        """Return the default resources, deserialized if they are a serialized object."""
        return MontyDecoder().process_decoded(self.resources)

    @abc.abstractmethod
    def get_scheduler_io(self) -> BaseSchedulerIO | BaseAPISchedulerIO:
        """Return the qtoolkit scheduler of the worker."""

    @abc.abstractmethod
    def get_transfer_backend(self) -> BaseTransfer:
        """Return the host or cloud storage used to transfer the files of this worker."""

    def get_execution_cmd(self, run_dir: str | Path) -> str:
        """Return the command that runs the Job in ``run_dir``."""
        return (self.execution_cmd or "jf -fe execution run {}").format(run_dir)

    def get_remote_store_dir(self, run_dir: str | Path) -> str | Path:
        """Return the folder of the files of the remote store, as the Job sees it."""
        return run_dir

    @property
    @abc.abstractmethod
    def cli_info(self) -> dict:
        """
        Short information about the worker to be displayed in the command line
        interface.

        Returns
        -------
        A dictionary with the Worker short information.
        """

    @property
    def is_local(self) -> bool:
        return self.type == "local"

    @property
    def is_cloud(self) -> bool:
        return self.type == "cloud"

    @property
    def is_batch(self) -> bool:
        return False


class HostWorker(WorkerBase):
    """Base class for the workers that execute commands on a host."""

    _resources_cls: ClassVar[Any] = QResources

    scheduler_type: str | dict = Field(
        description="Type of the scheduler. Either a string depending on the values supported by QToolKit "
        "or a serialized representation of a (subclass of) BaseSchedulerIO"
    )
    work_dir: Path = Field(
        description="Absolute path of the directory of the worker where subfolders for "
        "executing the calculation will be created"
    )
    scheduler_username: str | None = Field(
        None,
        description="If defined, the list of jobs running on the worker will be fetched based on the"
        "username instead that from the list of job ids. May be necessary for some "
        "scheduler_type (e.g. SGE)",
    )
    timeout_execute: int = Field(
        60,
        description="Timeout for the execution of the commands in the worker "
        "(e.g. submitting a job)",
    )
    batch: BatchConfig | None = Field(
        None,
        description="Options for batch execution. If define the worker will be considered a batch worker",
    )
    sanitize_command: bool = Field(
        default=False,
        description="Sanitize the output of commands in case of failures due to spurious text produced"
        "by the worker shell.",
    )

    @field_validator("scheduler_type")
    @classmethod
    def check_scheduler_type(cls, scheduler_type: str | dict) -> str | dict:
        """Validator to check scheduler_type."""
        return cls._validate_scheduler_type(
            scheduler_type, scheduler_mapping, BaseSchedulerIO, "scheduler"
        )

    @field_validator("work_dir")
    @classmethod
    def check_work_dir(cls, v) -> Path:
        if not v.is_absolute():
            raise ValueError("`work_dir` must be an absolute path")
        return v

    @model_validator(mode="after")
    def check_batch_max_jobs(self) -> HostWorker:
        """
        Check that ``max_jobs`` is set for a batch worker.

        The runner needs it to determine how many batch processes to submit.
        """
        if self.batch is not None and self.max_jobs is None:
            raise ValueError(
                "`max_jobs` must be set for a batch worker: it is the maximum "
                "number of batch processes in the queue"
            )
        return self

    def get_scheduler_io(self) -> BaseSchedulerIO:
        """
        Get the scheduler IO from QToolKit depending on scheduler_type.

        Returns
        -------
        The instance of the scheduler_type.
        """
        if isinstance(self.scheduler_type, str):
            if self.scheduler_type not in scheduler_mapping:
                raise ConfigError(f"Unknown scheduler type {self.scheduler_type}")
            return scheduler_mapping[self.scheduler_type]()
        return MontyDecoder().process_decoded(self.scheduler_type)

    @abc.abstractmethod
    def get_host(self) -> BaseHost:
        """Return the Host object used in the Worker."""

    def get_transfer_backend(self) -> BaseHost:
        return self.get_host()

    @property
    def is_batch(self) -> bool:
        return self.batch is not None


class LocalWorker(HostWorker):
    """
    Worker representing the local host.

    Executes command directly.
    """

    type: Literal["local"] = Field(
        "local", description="The discriminator field to determine the worker type"
    )

    def get_host(self) -> BaseHost:
        """
        Return the LocalHost.

        Returns
        -------
        The LocalHost.
        """
        return LocalHost(
            timeout_execute=self.timeout_execute, sanitize=self.sanitize_command
        )

    @property
    def cli_info(self) -> dict:
        """
        Short information about the worker to be displayed in the command line
        interface.

        Returns
        -------
        A dictionary with the Worker short information.
        """
        return dict(
            scheduler_type=self.scheduler_type,
            work_dir=self.work_dir,
        )


class ConnectionData(BaseModel):
    """
    The representation of a fabric connection.
    Mainly used in case of nested gateways.
    """

    host: str = Field(description="The host to which to connect")
    user: str | None = Field(None, description="Login username")
    port: int | None = Field(None, description="Port number")
    password: str | None = Field(None, description="Login password")
    key_filename: str | list[str] | None = Field(
        None,
        description="The filename, or list of filenames, of optional private key(s) "
        "and/or certs to try for authentication",
    )
    passphrase: str | None = Field(
        None, description="Passphrase used for decrypting private keys"
    )
    gateway: str | ConnectionData | None = Field(
        None, description="A shell command string to use as a proxy or gateway"
    )
    connect_kwargs: dict | None = Field(
        None,
        description="Other keyword arguments passed to paramiko.client.SSHClient.connect",
    )

    def get_connect_kwargs(self) -> dict:
        """
        Return the fully filled connect_kwargs for Fabric.

        Returns
        -------
        The RemoteHost.
        """
        connect_kwargs = dict(self.connect_kwargs) if self.connect_kwargs else {}
        if self.password:
            connect_kwargs["password"] = self.password
        if self.key_filename:
            connect_kwargs["key_filename"] = self.key_filename
        if self.passphrase:
            connect_kwargs["passphrase"] = self.passphrase

        return connect_kwargs


class BaseRemoteWorker(HostWorker):
    """
    Base class for workers that connect to remote hosts via SSH.

    Contains all common SSH connection attributes. Subclasses must define
    their own `type` field and implement `get_host()`.
    """

    host: str = Field(description="The host to which to connect")
    user: str | None = Field(None, description="Login username")
    port: int | None = Field(None, description="Port number")
    password: str | None = Field(None, description="Login password")
    key_filename: str | list[str] | None = Field(
        None,
        description="The filename, or list of filenames, of optional private key(s) "
        "and/or certs to try for authentication",
    )
    passphrase: str | None = Field(
        None, description="Passphrase used for decrypting private keys"
    )
    gateway: str | ConnectionData | None = Field(
        None, description="A shell command string to use as a proxy or gateway"
    )
    forward_agent: bool | None = Field(
        None, description="Whether to enable SSH agent forwarding"
    )
    connect_timeout: int | None = Field(
        None, description="Connection timeout, in seconds"
    )
    connect_kwargs: dict | None = Field(
        None,
        description="Other keyword arguments passed to paramiko.client.SSHClient.connect",
    )
    inline_ssh_env: bool | None = Field(
        None,
        description="Whether to send environment variables 'inline' as prefixes in "
        "front of command strings",
    )
    keepalive: int | None = Field(
        60, description="Keepalive value in seconds passed to paramiko's transport"
    )
    shell_cmd: str | None = Field(
        "bash",
        description="The shell command used to execute the command remotely. If None "
        "the command is executed directly",
    )
    login_shell: bool = Field(
        default=True,
        description="Whether to use a login shell when executing the command",
    )
    interactive_login: bool = Field(
        default=False,
        description="Whether the authentication to the host should be interactive",
    )

    def _get_connect_kwargs(self) -> dict:
        """Build connect_kwargs dict with password/key/passphrase merged in."""
        connect_kwargs = dict(self.connect_kwargs) if self.connect_kwargs else {}
        if self.password:
            connect_kwargs["password"] = self.password
        if self.key_filename:
            connect_kwargs["key_filename"] = self.key_filename
        if self.passphrase:
            connect_kwargs["passphrase"] = self.passphrase
        return connect_kwargs


class RemoteWorker(BaseRemoteWorker):
    """
    Worker representing a remote host reached through an SSH connection.

    Uses a Fabric Connection. Check Fabric documentation for more details on the
    options defining a Connection.
    """

    type: Literal["remote"] = Field(
        "remote", description="The discriminator field to determine the worker type"
    )

    def get_host(self) -> BaseHost:
        """
        Return the RemoteHost for this worker.

        Returns
        -------
        RemoteHost
            The RemoteHost instance for this worker.
        """
        return RemoteHost(
            host=self.host,
            user=self.user,
            port=self.port,
            gateway=self.gateway,
            forward_agent=self.forward_agent,
            connect_timeout=self.connect_timeout,
            connect_kwargs=self._get_connect_kwargs(),
            inline_ssh_env=self.inline_ssh_env,
            timeout_execute=self.timeout_execute,
            keepalive=self.keepalive,
            shell_cmd=self.shell_cmd,
            login_shell=self.login_shell,
            interactive_login=self.interactive_login,
            sanitize=self.sanitize_command,
        )

    @property
    def cli_info(self) -> dict:
        """
        Short information about the worker to be displayed in the command line
        interface.

        Returns
        -------
        A dictionary with the Worker short information.
        """
        return dict(
            host=self.host,
            scheduler_type=self.scheduler_type,
            work_dir=self.work_dir,
        )


class SeparatedTransferWorker(BaseRemoteWorker):
    """
    Worker with separate hosts for commands and file transfers.

    This is useful for HPC systems where login nodes have SFTP disabled but a
    dedicated data transfer node is available (e.g., LRC at LBNL).

    Command execution goes through the main host connection, while file operations
    (put, get, mkdir, etc.) go through the transfer host.
    """

    type: Literal["separated_transfer"] = Field(
        "separated_transfer",
        description="The discriminator field to determine the worker type",
    )
    transfer: ConnectionData = Field(
        description="Connection data for the file transfer host. Use this when "
        "the main host has SFTP disabled but a dedicated transfer node is available. "
        "File operations (put/get) will use this connection while commands use the "
        "main host.",
    )

    def get_host(self) -> BaseHost:
        """
        Return a SeparatedTransferHost for this worker.

        Creates a host that delegates commands to the main connection and file
        operations to the transfer connection.

        Returns
        -------
        SeparatedTransferHost
            The host instance with separate command and transfer connections.
        """
        from jobflow_remote.remote.host import SeparatedTransferHost

        connect_kwargs = self._get_connect_kwargs()

        command_host = RemoteHost(
            host=self.host,
            user=self.user,
            port=self.port,
            gateway=self.gateway,
            forward_agent=self.forward_agent,
            connect_timeout=self.connect_timeout,
            connect_kwargs=connect_kwargs,
            inline_ssh_env=self.inline_ssh_env,
            timeout_execute=self.timeout_execute,
            keepalive=self.keepalive,
            shell_cmd=self.shell_cmd,
            login_shell=self.login_shell,
            interactive_login=self.interactive_login,
            sanitize=self.sanitize_command,
        )

        transfer_connect_kwargs = self.transfer.get_connect_kwargs()
        if not transfer_connect_kwargs:
            # Fall back to main connection credentials if not specified
            transfer_connect_kwargs = connect_kwargs

        transfer_host = RemoteHost(
            host=self.transfer.host,
            user=self.transfer.user or self.user,
            port=self.transfer.port or self.port,
            gateway=self.transfer.gateway,
            forward_agent=self.forward_agent,
            connect_timeout=self.connect_timeout,
            connect_kwargs=transfer_connect_kwargs,
            inline_ssh_env=self.inline_ssh_env,
            timeout_execute=self.timeout_execute,
            keepalive=self.keepalive,
            shell_cmd=self.shell_cmd,
            login_shell=self.login_shell,
            interactive_login=self.interactive_login,
            sanitize=self.sanitize_command,
        )

        return SeparatedTransferHost(
            command_host=command_host,
            transfer_host=transfer_host,
        )

    @property
    def cli_info(self) -> dict:
        """
        Short information about the worker to be displayed in the CLI.

        Returns
        -------
        dict
            A dictionary with the Worker short information.
        """
        return dict(
            host=self.host,
            transfer_host=self.transfer.host,
            scheduler_type=self.scheduler_type,
            work_dir=self.work_dir,
        )


class CloudWorker(WorkerBase):
    """Worker that runs jobs on a cloud scheduler and moves files through cloud storage.

    ``scheduler_kwargs`` are passed to the qtoolkit scheduler class selected by
    ``scheduler_type``, and ``storage_kwargs`` are passed to the storage class
    selected by ``storage_type``. For AWS Batch and S3, see the arguments of
    :class:`~qtoolkit.api.aws_batch.AWSBatchIO` and
    :class:`~jobflow_remote.remote.storage.s3.S3Storage`. When
    ``scheduler_type`` is a serialized scheduler dict, ``scheduler_kwargs`` is
    not used.

    If ``execution_cmd`` is not set, the job runs ``jf -fe execution run-cloud {}``.
    ``{}`` is replaced by the arguments of ``run-cloud``, which are the serialized
    storage, the job folder in the storage, and ``container_work_dir``.
    """

    type: Literal["cloud"] = Field(
        "cloud", description="The discriminator field to determine the worker type"
    )
    scheduler_type: str | dict = Field(
        description="Cloud scheduler type, a key of qtoolkit.api.api_scheduler_mapping, "
        "or a serialized BaseAPISchedulerIO dict.",
    )
    scheduler_kwargs: dict[str, Any] = Field(
        default_factory=dict,
        description="Keyword arguments for the cloud scheduler class "
        "(e.g. job_queue, job_definition and region_name for AWS Batch).",
    )
    work_dir: Path = Field(
        Path("/jf_work"),
        description="Folder in the storage under which the job folders are created. "
        "An absolute POSIX path, e.g. /jf_work.",
    )
    storage_type: str = Field(
        description="Cloud storage type, a key of "
        "jobflow_remote.remote.storage.cloud_storage_mapping.",
    )
    storage_kwargs: dict[str, Any] = Field(
        description="Keyword arguments for the cloud storage class "
        "(e.g. bucket, prefix and region_name for S3).",
    )
    container_work_dir: Path = Field(
        description="Folder inside the container under which the job folders are created, "
        "with the same paths as in the storage. The job folders are kept after the jobs. "
        "Use a file system mounted in all containers (e.g. EFS) so that jobs can read "
        "the folders of earlier jobs.",
    )

    @field_validator("scheduler_type")
    @classmethod
    def check_scheduler_type(cls, scheduler_type: str | dict) -> str | dict:
        if BaseAPISchedulerIO is None:
            raise ImportError(
                "CloudWorker needs a qtoolkit version with qtoolkit.api. Upgrade qtoolkit."
            )
        return cls._validate_scheduler_type(
            scheduler_type,
            api_scheduler_mapping,
            BaseAPISchedulerIO,
            "cloud scheduler",
        )

    @field_validator("work_dir", "container_work_dir")
    @classmethod
    def check_work_dir(cls, v) -> Path:
        if not v.is_absolute():
            raise ValueError("must be an absolute path")
        return v

    @field_validator("storage_type")
    @classmethod
    def check_storage_type(cls, storage_type: str) -> str:
        if storage_type not in cloud_storage_mapping:
            raise ValueError(f"Unknown storage type {storage_type}")
        return storage_type

    @model_validator(mode="before")
    @classmethod
    def check_no_batch_mode(cls, data: Any) -> Any:
        if isinstance(data, dict) and data.get("batch") is not None:
            raise ValueError(
                "jobflow-remote batch mode is not supported on CloudWorker."
            )
        return data

    @model_validator(mode="after")
    def check_kwargs(self) -> CloudWorker:
        # Building the scheduler and storage objects checks their keyword
        # arguments. It does not connect to the cloud.
        try:
            self.get_scheduler_io()
            self.get_storage()
        except TypeError as exc:
            raise ValueError(
                f"Invalid scheduler_kwargs or storage_kwargs: {exc}"
            ) from exc
        return self

    def get_scheduler_io(self) -> BaseAPISchedulerIO:
        """Return the qtoolkit BaseAPISchedulerIO of this worker."""
        if isinstance(self.scheduler_type, str):
            if self.scheduler_type not in api_scheduler_mapping:
                raise ConfigError(f"Unknown cloud scheduler type {self.scheduler_type}")
            sched_cls = api_scheduler_mapping[self.scheduler_type]
            return sched_cls(**self.scheduler_kwargs)
        return MontyDecoder().process_decoded(self.scheduler_type)

    def get_storage(self) -> BaseCloudStorage:
        """Return the cloud storage of this worker."""
        storage_cls = cloud_storage_mapping[self.storage_type]
        return storage_cls(**self.storage_kwargs)

    def get_transfer_backend(self) -> BaseCloudStorage:
        return self.get_storage()

    def get_execution_cmd(self, run_dir: str | Path) -> str:
        """Return the command that runs the Job of ``run_dir`` in the container."""
        storage = json.dumps(self.get_storage().as_container_dict())
        args = shlex.join([storage, str(run_dir), str(self.container_work_dir)])
        return (self.execution_cmd or "jf -fe execution run-cloud {}").format(args)

    def get_remote_store_dir(self, run_dir: str | Path) -> str:
        # The job runs in a folder of the container, which differs from run_dir.
        return "."

    @property
    def cli_info(self) -> dict:
        return dict(
            scheduler_type=self.scheduler_type,
            storage_type=self.storage_type,
            storage_uri=self.get_storage().get_uri(self.work_dir),
        )


WorkerConfig = Annotated[
    LocalWorker | RemoteWorker | SeparatedTransferWorker | CloudWorker,
    Field(discriminator="type"),
]


class ExecutionConfig(BaseModel):
    """Configuration to be set before and after the execution of a Job."""

    modules: list[str] | None = Field(None, description="list of modules to be loaded")
    export: dict[str, Any] | None = Field(
        None, description="dictionary with variable to be exported"
    )
    pre_run: str | None = Field(
        None, description="Other commands to be executed before the execution of a job"
    )
    post_run: str | None = Field(
        None, description="Commands to be executed after the execution of a job"
    )
    model_config = ConfigDict(extra="forbid")


class QueueConfig(BaseModel):
    store: dict = Field(
        default_factory=dict,
        description="Dictionary describing a maggma Store used for the queue data. "
        "Can contain the monty serialized dictionary or a dictionary with a 'type' "
        "specifying the Store subclass. Should be subclass of a MongoStore, as it "
        "requires to perform MongoDB actions. The collection is used to store the "
        "jobs",
        validate_default=True,
    )
    flows_collection: str = Field(
        "flows",
        description="The name of the collection containing information about the flows. "
        "Taken from the same database as the one defined in the store",
    )
    auxiliary_collection: str = Field(
        "jf_auxiliary",
        description="The name of the collection containing auxiliary information. "
        "Taken from the same database as the one defined in the store",
    )
    batches_collection: str = Field(
        "batches",
        description="The name of the collection containing batches information. "
        "Taken from the same database as the one defined in the store",
    )
    db_id_prefix: str | None = Field(
        None,
        description="a string defining the prefix added to the integer ID associated "
        "to each Job in the database",
    )

    @field_validator("store")
    @classmethod
    def check_store(cls, store: dict) -> dict:
        """Check that the queue configuration could be converted to a Store."""
        if store:
            try:
                deserialized_store = store_from_dict(store)
            except Exception as e:
                raise ValueError(
                    f"error while converting queue to a maggma store. Error: {traceback.format_exc()}"
                ) from e
            if not isinstance(deserialized_store, MongoStore):
                raise ValueError(
                    "The queue store should be a subclass of a "
                    f"MongoStore: {type(deserialized_store)} instead"
                )
        return store

    model_config = ConfigDict(extra="forbid")


class Project(BaseModel):
    """The configurations of a Project."""

    name: str = Field(description="The name of the project")
    base_dir: str | None = Field(
        None,
        description="The base directory containing the project related files. Default "
        "is a folder with the project name inside the projects folder",
        validate_default=True,
    )
    tmp_dir: str | None = Field(
        None,
        description="Folder where remote files are copied. Default a 'tmp' folder in base_dir",
        validate_default=True,
    )
    log_dir: str | None = Field(
        None,
        description="Folder containing all the logs. Default a 'log' folder in base_dir",
        validate_default=True,
    )
    daemon_dir: str | None = Field(
        None,
        description="Folder containing daemon related files. Default to a 'daemon' "
        "folder in base_dir",
        validate_default=True,
    )
    log_level: LogLevel = Field(LogLevel.INFO, description="The level set for logging")
    runner: RunnerOptions = Field(
        default_factory=RunnerOptions, description="The options for the Runner"
    )
    workers: dict[str, WorkerConfig] = Field(
        default_factory=dict,
        description="A dictionary with the worker name as keys and the worker "
        "configuration as values",
    )
    queue: QueueConfig = Field(
        description="The configuration of the Store used to store the states of"
        " the Jobs and the Flows",
    )
    exec_config: dict[str, ExecutionConfig] = Field(
        default_factory=dict,
        description="A dictionary with the ExecutionConfig name as keys and the "
        "ExecutionConfig configuration as values",
    )
    jobstore: dict = Field(
        default_factory=lambda: dict(DEFAULT_JOBSTORE),
        description="The JobStore used for the output. Can contain the monty "
        "serialized dictionary or the Store in the Jobflow format",
        validate_default=True,
        validation_alias=AliasChoices("jobstore", "JOB_STORE"),
    )
    remote_jobstore: dict | None = Field(
        None,
        description="The JobStore used for the data transfer between the Runner"
        "and the workers. Can be a string with the standard values",
    )
    metadata: dict | None = Field(
        None, description="A dictionary with metadata associated to the project"
    )
    optional_jobstores: dict[str, dict] | None = Field(
        default_factory=dict,
        description="A dictionary of optional JobStores that can be use to store "
        "outputs instead of the default jobstore. The key is the name used to "
        "refer to the JobStore.",
    )

    def get_jobstore(self, name: str | None = None) -> JobStore | None:
        """
        Generate an instance of the JobStore based on the configuration.

        Parameters
        ----------
        name
            name of the JobStore to fetch. If None the default JobStore,
            otherwise one of the optional_jobstores.

        Returns
        -------
        A JobStore
        """

        if name:
            if name not in self.optional_jobstores:
                raise ValueError(f"No JobStore named {name} defined in the project.")
            jobstore_dict = self.optional_jobstores[name]
        else:
            if not self.jobstore:
                return None
            jobstore_dict = self.jobstore
        if self.jobstore.get("@class") == "JobStore":
            return JobStore.from_dict(jobstore_dict)
        return JobStore.from_dict_spec(jobstore_dict)

    def get_queue_store(self):
        """
        Generate an instance of a maggma Store based on the queue configuration.

        Returns
        -------
        A maggma Store
        """
        return store_from_dict(self.queue.store)

    def get_job_controller(self):
        from jobflow_remote.jobs.jobcontroller import JobController

        return JobController.from_project(self)

    @field_validator("base_dir")
    @classmethod
    def check_base_dir(cls, base_dir: str, info: ValidationInfo) -> str:
        """Validator to set the default of base_dir based on the project name."""
        if not base_dir:
            from jobflow_remote import SETTINGS

            return str(Path(SETTINGS.projects_folder, info.data["name"]))
        return base_dir

    @field_validator("tmp_dir")
    @classmethod
    def check_tmp_dir(cls, tmp_dir: str, info: ValidationInfo) -> str:
        """Validator to set the default of tmp_dir based on the base_dir."""
        if not tmp_dir:
            return str(Path(info.data["base_dir"], "tmp"))
        return tmp_dir

    @field_validator("log_dir")
    @classmethod
    def check_log_dir(cls, log_dir: str, info: ValidationInfo) -> str:
        """Validator to set the default of log_dir based on the base_dir."""
        if not log_dir:
            return str(Path(info.data["base_dir"], "log"))
        return log_dir

    @field_validator("daemon_dir")
    @classmethod
    def check_daemon_dir(cls, daemon_dir: str, info: ValidationInfo) -> str:
        """Validator to set the default of daemon_dir based on the base_dir."""
        if not daemon_dir:
            return str(Path(info.data["base_dir"], "daemon"))
        return daemon_dir

    @field_validator("jobstore")
    @classmethod
    def check_jobstore(cls, jobstore: dict) -> dict:
        """Check that the jobstore configuration could be converted to a JobStore."""
        if jobstore:
            try:
                if jobstore.get("@class") == "JobStore":
                    JobStore.from_dict(jobstore)
                else:
                    JobStore.from_dict_spec(jobstore)
            except Exception as e:
                raise ValueError(
                    f"error while converting jobstore to JobStore. Error: {traceback.format_exc()}"
                ) from e
        return jobstore

    @model_validator(mode="after")
    def check_unique_jobs_handle_dir(self) -> Project:
        """
        Ensure ``batch.jobs_handle_dir`` is unique among batch workers that
        share a host.

        Sharing the same directory on the same host among multiple batch
        workers leads to unpredictable behaviour at run time, since the runner
        uses it to exchange information with the jobs being executed. The same
        path on different hosts is fine, as the two filesystems are
        independent. Hosts are compared via the ``__eq__`` of the
        ``BaseHost`` returned by ``worker.get_host()``.
        """
        seen: dict[tuple[BaseHost, Path], str] = {}
        for worker_name, worker in self.workers.items():
            if not worker.is_batch:
                continue
            key = (worker.get_host(), Path(worker.batch.jobs_handle_dir))
            if key in seen:
                raise ValueError(
                    f"Workers {seen[key]!r} and {worker_name!r} share the "
                    f"same `jobs_handle_dir` ({key[1]}) on the same host. It "
                    "must be unique across batch workers that share a host, "
                    "to avoid unpredictable behaviour at run time."
                )
            seen[key] = worker_name
        return self

    @field_validator("optional_jobstores")
    @classmethod
    def check_optional_jobstore(cls, optional_jobstores: dict) -> dict:
        """Check that the jobstore configuration could be converted to a JobStore."""
        if optional_jobstores:
            for name, jobstore_dict in optional_jobstores.items():
                try:
                    if jobstore_dict.get("@class") == "JobStore":
                        JobStore.from_dict(jobstore_dict)
                    else:
                        JobStore.from_dict_spec(jobstore_dict)
                except Exception as e:
                    raise ValueError(
                        f"error while converting optional jobstore to JobStore: {name}. Error: {traceback.format_exc()}"
                    ) from e
        return optional_jobstores

    @property
    def has_interactive_workers(self) -> bool:
        """
        True if any of the workers have interactive_login set to True.
        """
        for worker in self.workers.values():
            if isinstance(worker, BaseRemoteWorker) and worker.interactive_login:
                return True
        return False

    model_config = ConfigDict(extra="forbid")


class ConfigError(Exception):
    """A generic Exception related to the configuration."""


class ProjectUndefinedError(ConfigError):
    """Exception raised if the Project has not been defined or could not be determined."""


class ProjectParsingError(ConfigError):
    """Exception raised if the Project does not exist or could not be parsed."""

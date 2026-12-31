import pytest
from pydantic_core import ValidationError


def test_scheduler_type_subclass():
    from qtoolkit.io.base import BaseSchedulerIO
    from qtoolkit.io.slurm import SlurmIO

    from jobflow_remote.config.base import LocalWorker
    from jobflow_remote.testing import MyShellIO

    with pytest.raises(ValidationError, match=r"Unknown scheduler type dodo"):
        LocalWorker.model_validate(
            {"work_dir": "/fakeworkdir", "scheduler_type": "dodo"}
        )

    worker = LocalWorker.model_validate(
        {"work_dir": "/fakeworkdir", "scheduler_type": "slurm"}
    )
    assert isinstance(worker.get_scheduler_io(), SlurmIO)

    with pytest.raises(
        ValidationError,
        match=r"The scheduler_type should either be a str or an as_dict of a subclass of BaseSchedulerIO",
    ):
        LocalWorker.model_validate(
            {
                "work_dir": "/fakeworkdir",
                "scheduler_type": {"dict": "not_an_msonable_as_dict"},
            }
        )

    worker = LocalWorker.model_validate(
        {"work_dir": "/fakeworkdir", "scheduler_type": MyShellIO().as_dict()}
    )

    sched_io = worker.get_scheduler_io()
    assert isinstance(sched_io, MyShellIO)
    assert isinstance(sched_io, BaseSchedulerIO)
    assert sched_io.USERNAME_MAXCHARS == MyShellIO.USERNAME_MAXCHARS


def test_remote_worker_returns_remote_host():
    """Test that RemoteWorker returns a RemoteHost."""
    from jobflow_remote.config.base import RemoteWorker
    from jobflow_remote.remote.host import RemoteHost

    worker = RemoteWorker.model_validate(
        {
            "host": "login.cluster.edu",
            "work_dir": "/scratch/work",
            "scheduler_type": "slurm",
        }
    )
    host = worker.get_host()
    assert isinstance(host, RemoteHost)
    assert host.host == "login.cluster.edu"


def test_separated_transfer_worker():
    """Test that SeparatedTransferWorker returns a SeparatedTransferHost."""
    from jobflow_remote.config.base import SeparatedTransferWorker
    from jobflow_remote.remote.host import SeparatedTransferHost

    worker = SeparatedTransferWorker.model_validate(
        {
            "host": "login.cluster.edu",
            "work_dir": "/scratch/work",
            "scheduler_type": "slurm",
            "transfer": {"host": "dtn.cluster.edu"},
        }
    )
    host = worker.get_host()
    assert isinstance(host, SeparatedTransferHost)
    assert host.command_host.host == "login.cluster.edu"
    assert host.transfer_host.host == "dtn.cluster.edu"


def test_separated_transfer_worker_inherits_credentials():
    """Test that transfer host inherits credentials from main host if not specified."""
    from jobflow_remote.config.base import SeparatedTransferWorker

    worker = SeparatedTransferWorker.model_validate(
        {
            "host": "login.cluster.edu",
            "user": "testuser",
            "port": 2222,
            "work_dir": "/scratch/work",
            "scheduler_type": "slurm",
            "transfer": {"host": "dtn.cluster.edu"},
        }
    )
    host = worker.get_host()
    # Transfer host should inherit user and port from main host
    assert host.transfer_host.user == "testuser"
    assert host.transfer_host.port == 2222


def test_separated_transfer_worker_cli_info():
    """Test that cli_info includes transfer host information."""
    from jobflow_remote.config.base import SeparatedTransferWorker

    worker = SeparatedTransferWorker.model_validate(
        {
            "host": "login.cluster.edu",
            "work_dir": "/scratch/work",
            "scheduler_type": "slurm",
            "transfer": {"host": "dtn.cluster.edu"},
        }
    )
    info = worker.cli_info
    assert info["host"] == "login.cluster.edu"
    assert info["transfer_host"] == "dtn.cluster.edu"


def test_project_unique_jobs_handle_dir():
    """Test that the Project rejects duplicate ``batch.jobs_handle_dir``
    only when the workers share a host."""
    from jobflow_remote.config.base import Project

    def _local_worker(work_dir: str, handle_dir: str) -> dict:
        return {
            "type": "local",
            "scheduler_type": "shell",
            "work_dir": work_dir,
            "batch": {
                "jobs_handle_dir": handle_dir,
                "work_dir": work_dir + "_batch",
            },
        }

    def _remote_worker(host: str, work_dir: str, handle_dir: str) -> dict:
        return {
            "type": "remote",
            "host": host,
            "scheduler_type": "slurm",
            "work_dir": work_dir,
            "batch": {
                "jobs_handle_dir": handle_dir,
                "work_dir": work_dir + "_batch",
            },
        }

    def _project_dict(workers: dict) -> dict:
        return {
            "name": "test_project",
            "queue": {"store": {}},
            "workers": workers,
        }

    # Distinct directories on the same host are accepted
    Project.model_validate(
        _project_dict(
            {
                "w1": _local_worker("/some/test/path/work1", "/some/test/path/h1"),
                "w2": _local_worker("/some/test/path/work2", "/some/test/path/h2"),
            }
        )
    )

    # Identical directories on the same host are rejected
    with pytest.raises(
        ValidationError,
        match=r"share the same `jobs_handle_dir`",
    ):
        Project.model_validate(
            _project_dict(
                {
                    "w1": _local_worker(
                        "/some/test/path/work1", "/some/test/path/same"
                    ),
                    "w2": _local_worker(
                        "/some/test/path/work2", "/some/test/path/same"
                    ),
                }
            )
        )

    # Trailing-slash variants on the same host are treated as equal by Path
    with pytest.raises(
        ValidationError,
        match=r"share the same `jobs_handle_dir`",
    ):
        Project.model_validate(
            _project_dict(
                {
                    "w1": _local_worker(
                        "/some/test/path/work1", "/some/test/path/same/"
                    ),
                    "w2": _local_worker(
                        "/some/test/path/work2", "/some/test/path/same"
                    ),
                }
            )
        )

    # The same path on different hosts is fine: the filesystems are independent
    Project.model_validate(
        _project_dict(
            {
                "w1": _remote_worker(
                    "host_a", "/some/test/path/work1", "/some/test/path/same"
                ),
                "w2": _remote_worker(
                    "host_b", "/some/test/path/work2", "/some/test/path/same"
                ),
            }
        )
    )

    # Different paths on different remote hosts are also accepted
    Project.model_validate(
        _project_dict(
            {
                "w1": _remote_worker(
                    "host_a", "/some/test/path/work1", "/some/test/path/h1"
                ),
                "w2": _remote_worker(
                    "host_b", "/some/test/path/work2", "/some/test/path/h2"
                ),
            }
        )
    )


def test_separated_transfer_worker_transfer_own_credentials():
    """Test that transfer host uses its own credentials when specified."""
    from jobflow_remote.config.base import SeparatedTransferWorker

    worker = SeparatedTransferWorker.model_validate(
        {
            "host": "login.cluster.edu",
            "user": "mainuser",
            "password": "mainpassword",
            "work_dir": "/scratch/work",
            "scheduler_type": "slurm",
            "transfer": {
                "host": "dtn.cluster.edu",
                "user": "transferuser",
                "password": "transferpassword",
            },
        }
    )
    host = worker.get_host()
    # Transfer host should use its own credentials
    assert host.transfer_host.user == "transferuser"
    # Connect kwargs should include the transfer password
    assert host.transfer_host.connect_kwargs.get("password") == "transferpassword"
    # Command host should use main credentials
    assert host.command_host.user == "mainuser"
    assert host.command_host.connect_kwargs.get("password") == "mainpassword"


def test_worker_resources():
    from qtoolkit.core.data_objects import QResources

    from jobflow_remote.config.base import LocalWorker

    def get_worker(resources):
        return LocalWorker(work_dir="/w", scheduler_type="slurm", resources=resources)

    qresources = QResources(processes=4)
    for resources, expected in (
        (None, None),
        ({}, {}),
        ({"ntasks": 4}, {"ntasks": 4}),
        (qresources.as_dict(), qresources),
    ):
        worker = get_worker(resources)
        assert worker.resources == resources
        assert worker.get_resources() == expected

    with pytest.raises(ValidationError, match="Invalid serialized `resources`"):
        get_worker({**qresources.as_dict(), "wrong": 1})
    shell_io = {"@module": "qtoolkit.io.shell", "@class": "ShellIO"}
    with pytest.raises(ValidationError, match="must be a dict or a serialized"):
        get_worker(shell_io)


def test_cloud_worker():
    pytest.importorskip("qtoolkit.api")
    import json
    import shlex

    from qtoolkit.api import AWSBatchIO
    from qtoolkit.io.slurm import SlurmIO

    from jobflow_remote.config.base import CloudWorker, LocalWorker, Project
    from jobflow_remote.remote.storage import S3Storage

    worker_dict = {
        "type": "cloud",
        "scheduler_type": "aws_batch",
        "scheduler_kwargs": {"job_queue": "q", "job_definition": "jd"},
        "storage_type": "s3",
        "storage_kwargs": {"bucket": "b", "prefix": "p", "profile_name": "my_profile"},
        "container_work_dir": "/mnt/jfr",
    }
    worker = Project(name="p", queue={}, workers={"w": worker_dict}).workers["w"]
    assert isinstance(worker, CloudWorker)
    assert worker.is_cloud
    assert not worker.is_local
    assert not worker.is_batch
    assert worker.cli_info["storage_uri"] == "s3://b/p/jf_work"
    assert isinstance(worker.get_scheduler_io(), AWSBatchIO)
    assert worker.get_transfer_backend() == S3Storage(**worker_dict["storage_kwargs"])

    # the command has the serialized storage without the profile
    cmd = shlex.split(worker.get_execution_cmd("/jf_work/job"))
    assert cmd[:-3] == ["jf", "-fe", "execution", "run-cloud"]
    storage = S3Storage.from_dict(json.loads(cmd[-3]))
    assert storage == S3Storage(bucket="b", prefix="p")
    assert cmd[-2:] == ["/jf_work/job", "/mnt/jfr"]
    assert worker.get_remote_store_dir("/jf_work/job") == "."

    worker = CloudWorker(**worker_dict, execution_cmd="my_cmd {}")
    assert shlex.split(worker.get_execution_cmd("/jf_work/job")) == [
        "my_cmd",
        *cmd[-3:],
    ]

    local_worker = LocalWorker(work_dir="/w", scheduler_type="shell")
    assert local_worker.get_execution_cmd("/w/job") == "jf -fe execution run /w/job"
    assert local_worker.get_remote_store_dir("/w/job") == "/w/job"

    # a serialized scheduler
    scheduler_type = AWSBatchIO(job_queue="q2").as_dict()
    worker = CloudWorker(**{**worker_dict, "scheduler_type": scheduler_type})
    assert worker.get_scheduler_io().job_queue == "q2"

    for name in ("scheduler_type", "storage_type", "container_work_dir"):
        with pytest.raises(ValidationError, match=name):
            CloudWorker(**{k: v for k, v in worker_dict.items() if k != name})

    for update, match in (
        ({"scheduler_type": "slurm"}, "Unknown cloud scheduler type"),
        ({"scheduler_type": SlurmIO().as_dict()}, "BaseAPISchedulerIO"),
        ({"scheduler_kwargs": {"wrong": 1}}, "Invalid scheduler_kwargs"),
        ({"storage_type": "wrong"}, "Unknown storage type"),
        ({"storage_kwargs": {"bucket": "b", "prefix": "../p"}}, r"\.\."),
        ({"work_dir": "jf_work"}, "must be an absolute path"),
        ({"container_work_dir": "jfr"}, "must be an absolute path"),
        ({"batch": {"jobs_handle_dir": "/h", "work_dir": "/w"}}, "batch mode is not"),
    ):
        with pytest.raises(ValidationError, match=match):
            CloudWorker(**{**worker_dict, **update})


def test_cloud_worker_gcp():
    gcp_batch = pytest.importorskip("qtoolkit.api.gcp_batch")

    from jobflow_remote.config.base import CloudWorker
    from jobflow_remote.remote.storage import GCSStorage

    worker_dict = {
        "scheduler_type": "gcp_batch",
        "scheduler_kwargs": {
            "project_id": "my-project",
            "region": "us-central1",
            "job_template": {"labels": {"a": "b"}},
        },
        "storage_type": "gcs",
        "storage_kwargs": {"bucket": "b", "prefix": "p"},
        "container_work_dir": "/mnt/jfr",
    }
    worker = CloudWorker(**worker_dict)
    assert worker.cli_info["storage_uri"] == "gs://b/p/jf_work"
    assert isinstance(worker.get_scheduler_io(), gcp_batch.GCPBatchIO)
    assert worker.get_scheduler_io().job_template == {"labels": {"a": "b"}}
    assert worker.get_transfer_backend() == GCSStorage(bucket="b", prefix="p")

    with pytest.raises(ValidationError, match="project_id"):
        CloudWorker(**{**worker_dict, "scheduler_kwargs": {"region": "us-central1"}})


def test_cloud_worker_kubernetes():
    kubernetes = pytest.importorskip("qtoolkit.api.kubernetes")

    from jobflow_remote.config.base import CloudWorker

    worker_dict = {
        "scheduler_type": "kubernetes",
        "scheduler_kwargs": {
            "namespace": "jfr",
            "context": "my-cluster",
            "job_template": {"spec": {"backoffLimit": 2}},
        },
        "storage_type": "s3",
        "storage_kwargs": {"bucket": "b", "prefix": "p"},
        "container_work_dir": "/mnt/jfr",
    }
    scheduler_io = CloudWorker(**worker_dict).get_scheduler_io()
    assert isinstance(scheduler_io, kubernetes.KubernetesIO)
    assert scheduler_io.namespace == "jfr"
    assert scheduler_io.context == "my-cluster"
    assert scheduler_io.job_template == {"spec": {"backoffLimit": 2}}

    with pytest.raises(ValidationError, match="job_queue"):
        CloudWorker(**{**worker_dict, "scheduler_kwargs": {"job_queue": "q"}})

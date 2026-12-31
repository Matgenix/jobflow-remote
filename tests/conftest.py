import inspect
import logging
import logging.config
import os
import random
import shutil
import sys
import time
import warnings
from contextlib import contextmanager
from functools import partial
from pathlib import Path

import pytest
from rich.console import Console


@pytest.fixture()
def patch_cli_consoles(monkeypatch):
    import jobflow_remote.cli

    err_console = Console(force_terminal=True, stderr=True, width=1000)
    out_console = Console(force_terminal=True, width=1000)
    # The out_console and err_console have to be patched everywhere they are imported
    # Doing this only for the cli
    for _mod_name, module in inspect.getmembers(jobflow_remote.cli, inspect.ismodule):
        if hasattr(module, "err_console"):
            monkeypatch.setattr(module, "err_console", err_console)
        if hasattr(module, "out_console"):
            monkeypatch.setattr(module, "out_console", out_console)


@pytest.fixture()
def run_check_cli(patch_cli_consoles):
    from jobflow_remote.testing.cli import run_check_cli

    return run_check_cli


@pytest.fixture(scope="session")
def test_dir():
    module_dir = Path(__file__).resolve().parent
    test_dir = module_dir / "test_data"
    return test_dir.resolve()


@pytest.fixture(scope="session")
def coverage_file(request):
    """Fixture to get the absolute path of the pytest-cov coverage file, ensuring it exists."""
    cov_plugin = request.config.pluginmanager.get_plugin("_cov")
    if cov_plugin:
        cov_controller = getattr(cov_plugin, "cov_controller", None)
        if cov_controller:
            data_file = (
                cov_controller.cov.config.data_file
            )  # Could be relative or absolute
            # Check if data_file is already absolute
            if not os.path.isabs(data_file):
                invocation_dir = (
                    request.config.invocation_dir
                )  # Pytest's invocation dir
                data_file = os.path.join(
                    invocation_dir, data_file
                )  # Convert to absolute path
            return data_file
    return None  # Return None if pytest-cov is inactive or file doesn't exist


@pytest.fixture(scope="session")
def log_to_stdout() -> None:
    import logging
    import sys

    # Set Logging
    root = logging.getLogger()
    root.setLevel(logging.DEBUG)
    ch = logging.StreamHandler(sys.stdout)
    formatter = logging.Formatter(
        "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
    )
    ch.setFormatter(formatter)
    root.addHandler(ch)


@pytest.fixture(scope="session")
def clean_dir(debug_mode):
    import os
    import shutil
    import tempfile

    old_cwd = os.getcwd()
    newpath = tempfile.mkdtemp()
    os.chdir(newpath)
    yield
    if debug_mode:
        print(f"Tests ran in {newpath}")
    else:
        os.chdir(old_cwd)
        shutil.rmtree(newpath)


@pytest.fixture()
def tmp_dir():
    """Same as clean_dir but is fresh for every test."""
    import os
    import shutil
    import tempfile

    old_cwd = os.getcwd()
    new_path = tempfile.mkdtemp()
    os.chdir(new_path)
    yield Path(new_path)
    os.chdir(old_cwd)
    shutil.rmtree(new_path)


@pytest.fixture(scope="session")
def tmp_proj_work_dirs(pytestconfig):
    import tempfile

    tmp_proj_dir: Path = Path(tempfile.mkdtemp())

    original_jf_remote_projects_folder = os.environ.get("JFREMOTE_PROJECTS_FOLDER")
    original_jf_remote_project = os.environ.get("JFREMOTE_PROJECT")
    original_config_file = os.environ.get("JFREMOTE_CONFIG_FILE")

    os.environ["JFREMOTE_PROJECTS_FOLDER"] = str(tmp_proj_dir.resolve())
    workdir = tmp_proj_dir / "jfr"
    workdir.mkdir(exist_ok=True)

    yield tmp_proj_dir, workdir

    # Reset environment variables if they were set elsewhere
    if original_jf_remote_projects_folder is not None:
        os.environ["JFREMOTE_PROJECTS_FOLDER"] = original_jf_remote_projects_folder
    if original_jf_remote_project is not None:
        os.environ["JFREMOTE_PROJECT"] = original_jf_remote_project
    if original_config_file is not None:
        os.environ["JFREMOTE_CONFIG_FILE"] = original_config_file

    if pytestconfig.getoption("keep_containers_alive"):
        print("\n * Containers are kept alive ... also keeping project configuration:")
        print(f"\n  - Directory for project configuration file: {tmp_proj_dir}")
    elif tmp_proj_dir.exists():
        shutil.rmtree(tmp_proj_dir)


@pytest.fixture(scope="session")
def debug_mode() -> bool:
    return False


def _get_random_name(length=6):
    return "".join(random.choice("abcdef") for _ in range(length))


@pytest.fixture(scope="session")
def random_project_name():
    return _get_random_name()


@pytest.fixture()
def daemon_manager(random_project_name, job_controller):
    from jobflow_remote.jobs.daemon import DaemonError, DaemonManager, DaemonStatus
    from jobflow_remote.utils.db import MissingDocumentError

    dm = DaemonManager.from_project_name(random_project_name)
    yield dm
    # make sure that the following actions on the daemon can be performed
    # by cleaning the document in the DB. Since the running_runner document
    # has been added at a later stage handle the cases where the document is
    # not present. It should be added for kill and shut_down to work.
    try:
        job_controller.clean_running_runner(break_lock=True)
    except MissingDocumentError:
        job_controller.auxiliary.insert_one({"running_runner": None})
    # kill processes and shut down daemon (otherwise will remain in the STOPPED state)
    dm.kill(raise_on_error=True, enforce_runner_doc=False)
    time.sleep(0.5)
    dm.shut_down(raise_on_error=True, enforce_runner_doc=False)
    for _ in range(10):
        time.sleep(1)
        try:
            if dm.check_status() == DaemonStatus.SHUT_DOWN:
                break
        except DaemonError:
            pass
    else:
        warnings.warn(
            "daemon manager did not shut down within the expected time", stacklevel=2
        )


@pytest.fixture()
def runner(patch_project):
    from jobflow_remote.jobs.runner import Runner

    runner = Runner()
    yield runner
    runner.cleanup()


@pytest.fixture(autouse=True)
def reset_logging_config():
    """
    CLI tests run initialize_cli_logger that changes the log handlers and
    prevents the caplog fixture from working correctly. This removes
    the additional handler and restores previous handlers.

    Applied to all tests for safety.
    """
    from rich.logging import RichHandler

    # Store initial propagate state for all loggers
    initial_states = {
        name: logging.getLogger(name).propagate
        for name in logging.root.manager.loggerDict
    }

    yield

    # Remove any RichHandlers and restore propagate flags
    for name, was_propagating in initial_states.items():
        logger = logging.getLogger(name)
        logger.handlers = [h for h in logger.handlers if not isinstance(h, RichHandler)]
        logger.propagate = was_propagating
        logger.disabled = False  # Re-enable any disabled loggers


@pytest.fixture(scope="session")
def upgrade_test_dir(test_dir):
    """
    Path to the test data directory used for upgrade tests.

    Returns:
        Path: Path to the test data directory used for upgrade tests.
    """

    return test_dir / "upgrade"


@pytest.hookimpl(tryfirst=True, hookwrapper=True)
def pytest_runtest_makereport(item, call):
    """
    Hook to set the report of the test. Needed to check if a test failed.
    """
    outcome = yield
    report = outcome.get_result()
    if report.when == "call":
        item.rep_call = report


@pytest.fixture(scope="session")
def shared_test_out_dir(tmp_path_factory):
    """
    Fixture to lazily create a shared temporary directory to store the dump
    of MongoDB for failed tests and move them to store as an artifact is
    running on github.
    """
    import os

    _tmp_dir = None

    def get_or_create():
        nonlocal _tmp_dir
        if _tmp_dir is None:
            _tmp_dir = Path(tmp_path_factory.mktemp("shared_test_dir"))
        return _tmp_dir

    yield get_or_create

    # If on github and the folder was created (i.e., some test failed), move
    # it so that it can be uploaded as an artifact.
    if os.getenv("GITHUB_WORKSPACE") and _tmp_dir:
        artifact_path = Path(os.getenv("GITHUB_WORKSPACE")) / "test_folder"
        os.rename(_tmp_dir, artifact_path)

        print(f"Database dump saved as artifact: {artifact_path}")


@pytest.fixture()
def job_controller(random_project_name, request, shared_test_out_dir, patch_project):
    """Yields a jobcontroller instance for the test suite that also sets up the
    jobstore, resetting it after every test.

    Notes:
        This job_controller fixture depends on patch_project to make sure that patch_project
        is called before initializing the JobController object. The patch_project fixture is
        not explicitly used within this fixture though.
    """
    from monty.serialization import dumpfn

    from jobflow_remote.jobs.jobcontroller import JobController

    jc = JobController.from_project_name(random_project_name)
    assert jc.reset(max_limit=0)
    yield jc

    if hasattr(request.node, "rep_call") and request.node.rep_call.failed:
        target_dir = shared_test_out_dir()

        # use the test name (including parameters) as a target folder
        test_name = request.node.name
        sanitized_test_name = "".join(c if c.isalnum() else "_" for c in test_name)

        test_dump_dir = target_dir / sanitized_test_name
        test_dump_dir.mkdir(parents=True, exist_ok=True)

        # don't use the backup to create indented json files for easier access

        for coll in [jc.jobs, jc.flows, jc.auxiliary]:
            dump_file_path = test_dump_dir / f"{coll.name}.json"
            dumpfn(list(coll.find()), dump_file_path, indent=2)

        print(f"Data dumped to {test_dump_dir}")


@pytest.fixture()
def s3_storage(monkeypatch):
    """An S3Storage with a prefix, in a bucket of a mock AWS account."""
    boto3 = pytest.importorskip("boto3")
    moto = pytest.importorskip("moto")

    from jobflow_remote.remote.storage import S3Storage

    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "testing")

    with moto.mock_aws(config={"batch": {"use_docker": False}}):
        boto3.client("s3", region_name="us-east-1").create_bucket(Bucket="jf-bucket")
        yield S3Storage(bucket="jf-bucket", prefix="proj", region_name="us-east-1")


@pytest.fixture()
def gcs_storage(monkeypatch):
    """A GCSStorage with a prefix, in a bucket of a local storage emulator."""
    emulator = pytest.importorskip("gcp_storage_emulator.server")
    pytest.importorskip("google.cloud.storage")
    import socket

    from jobflow_remote.remote.storage import GCSStorage

    with socket.socket() as sock:
        sock.bind(("localhost", 0))
        port = sock.getsockname()[1]
    monkeypatch.setenv("STORAGE_EMULATOR_HOST", f"http://localhost:{port}")
    server = emulator.create_server(
        "localhost", port, in_memory=True, default_bucket="jf-bucket"
    )
    server.start()
    yield GCSStorage(bucket="jf-bucket", prefix="proj")
    server.stop()


@pytest.fixture()
def cloud_worker_dict(s3_storage, tmp_path):
    """The configuration of a CloudWorker with AWS Batch in the mock AWS account."""
    pytest.importorskip("qtoolkit.api")
    import boto3

    iam = boto3.client("iam", region_name="us-east-1")
    role = iam.create_role(RoleName="batch-role", AssumeRolePolicyDocument="{}")
    batch = boto3.client("batch", region_name="us-east-1")
    compute_env = batch.create_compute_environment(
        computeEnvironmentName="jf-compute-env",
        type="UNMANAGED",
        serviceRole=role["Role"]["Arn"],
    )
    batch.create_job_queue(
        jobQueueName="jf-queue",
        state="ENABLED",
        priority=1,
        computeEnvironmentOrder=[
            {"order": 1, "computeEnvironment": compute_env["computeEnvironmentArn"]}
        ],
    )
    batch.register_job_definition(
        jobDefinitionName="jf-job-def",
        type="container",
        containerProperties={"image": "python:3.12", "vcpus": 1, "memory": 1024},
    )

    return {
        "type": "cloud",
        "scheduler_type": "aws_batch",
        "scheduler_kwargs": {
            "job_queue": "jf-queue",
            "job_definition": "jf-job-def",
            "region_name": "us-east-1",
        },
        "storage_type": "s3",
        "storage_kwargs": {
            "bucket": s3_storage.bucket,
            "prefix": s3_storage.prefix,
            "region_name": s3_storage.region_name,
        },
        "container_work_dir": str(tmp_path / "container"),
    }


@pytest.fixture()
def gcp_worker_dict(gcs_storage, tmp_path, monkeypatch):
    """The configuration of a CloudWorker with a mock Google Cloud Batch client."""
    gcp_batch = pytest.importorskip("qtoolkit.api.gcp_batch")
    batch_v1 = pytest.importorskip("google.cloud.batch_v1")
    from unittest.mock import create_autospec

    client = create_autospec(batch_v1.BatchServiceClient, instance=True)
    client.get_job.side_effect = lambda name, **_kwargs: batch_v1.Job(
        name=name, status={"state": "SUCCEEDED"}
    )
    monkeypatch.setattr(gcp_batch.GCPBatchIO, "_create_client", lambda _self: client)

    container = {"imageUri": "python:3.12"}
    return {
        "type": "cloud",
        "scheduler_type": "gcp_batch",
        "scheduler_kwargs": {
            "project_id": "my-project",
            "region": "us-central1",
            "job_template": {
                "taskGroups": [{"taskSpec": {"runnables": [{"container": container}]}}]
            },
        },
        "storage_type": "gcs",
        "storage_kwargs": {"bucket": gcs_storage.bucket, "prefix": gcs_storage.prefix},
        "container_work_dir": str(tmp_path / "container"),
    }


@pytest.fixture()
def job_controller_drop(random_project_name, job_controller):
    """Yields a jobcontroller instance for the test suite that also sets up the
    jobstore. Drops the database at the end of the test.
    Useful for tests that may leave entries in the DB that are not cleaned with
    a reset.
    """
    try:
        yield job_controller
    finally:
        job_controller.db.client.drop_database(job_controller.db)


def pytest_collection_modifyitems(config, items):
    from importlib.metadata import version

    from packaging.version import Version

    valid_markers = {"unit", "db", "integration"}

    jobflow_version = Version(version("jobflow"))

    for item in items:
        requires_jobflow = item.get_closest_marker("requires_jobflow")
        if requires_jobflow:
            min_version = requires_jobflow.args[0]
            if jobflow_version < Version(min_version):
                item.add_marker(
                    pytest.mark.skip(
                        reason=f"Requires jobflow>={min_version}, "
                        f"installed version is {jobflow_version}"
                    )
                )

        if item.nodeid.startswith(os.path.join("tests", "integration", "")):
            item.add_marker(pytest.mark.integration)
        elif item.nodeid.startswith(os.path.join("tests", "db", "")):
            item.add_marker(pytest.mark.db)
        elif item.nodeid.startswith(os.path.join("tests", "unit", "")):
            item.add_marker(pytest.mark.unit)
        elif len(valid_markers.intersection(item.keywords.keys())) != 1:
            raise RuntimeError(
                "Tests should be marked as either unit, db "
                "or integration, or be in one of the corresponding "
                "folders for unit, db or integration tests."
            )

    # Ensure each test has exactly one marker from the valid set
    for item in items:
        applied_markers = set(item.keywords.keys())
        # Check that the test has exactly one valid marker
        matching_markers = applied_markers.intersection(valid_markers)
        if len(matching_markers) != 1:
            raise AssertionError(
                f"Test {item.nodeid} should be marked with one of the test type markers "
                f"({', '.join(valid_markers)}).\n"
                f"Found: {matching_markers}"
            )


def pytest_addoption(parser):
    """Add a command-line option to enable the reporting of the coverage per flag."""
    parser.addoption(
        "--coverage-per-flag",
        action="store_true",
        default=False,
        dest="coverage_per_flag",
        help="Enable the reporting of the coverage per flag.",
    )
    parser.addoption(
        "--copy-files-from-containers",
        "--cffc",
        action="store_true",
        default=False,
        dest="copy_files_from_containers",
        help="Copy back the files from the containers.",
    )
    parser.addoption(
        "--keep-containers-alive",
        "--kca",
        action="store_true",
        default=False,
        dest="keep_containers_alive",
        help="Keep the containers alive for inspection.",
    )


def pytest_sessionstart(session):
    if session.config.getoption("coverage_per_flag"):
        import coverage

        # This part is not used in the GitHub testing workflows.
        # The goal is to be able to test the coverage per flag locally.
        # If the --coverage-per-flag option is set, the normal execution of pytest
        # is modified. Three pytest sessions (for each of the unit/db/integration markers
        # are executed (see the pytest.main calls below).
        # The normal execution is exited at the end of this pytest_sessionstart.
        # In this procedure, we want to keep the other options passed initially to pytest.
        # Hence, we get the initial arguments, remove the --coverage-per-flag argument and
        # modify the last -m argument if any (pytest only considers the last -m argument,
        # the others are ignored).
        modified_args = [
            arg for arg in sys.argv[1:] if arg not in ("--coverage-per-flag",)
        ]
        if "-m" not in modified_args:
            index_last_minus_m = None
        else:
            index_last_minus_m = next(
                i for i, v in reversed(list(enumerate(modified_args))) if v == "-m"
            )

        for marker in ("unit", "db", "integration"):
            if index_last_minus_m is None:
                this_marker_args = ["-m", marker, *modified_args]
            else:
                this_marker_args = list(modified_args)
                marker_expr = this_marker_args[index_last_minus_m + 1]
                this_marker_args[index_last_minus_m + 1] = (
                    f"({marker_expr}) and {marker}"
                )

            session.config.option.cov_config = "pyproject.toml"
            session.config.option.cov = "jobflow_remote"
            os.environ["COVERAGE_FILE"] = f".coverage-{marker}"
            this_marker_args.extend(
                ["--cov=jobflow_remote", "--cov-config=pyproject.toml"]
            )
            pytest.main(this_marker_args)

        # Here we combine the different coverage files together. This is done manually here based
        # on which coverage files needed to be combined for each flag (defined in the coverage-flags.yaml file).
        # In the GitHub testing workflow, the same coverage-flags.yaml file is used by the codecov action
        # to combine and upload coverages to codecov.
        import yaml

        module_dir = Path(__file__).resolve().parent
        with open(module_dir / "coverage-flags.yml") as f:
            flags = yaml.safe_load(f)

        os.environ.pop("COVERAGE_FILE", None)
        for flag, cov_files in flags.items():
            cov = coverage.Coverage()
            cov.combine(cov_files, keep=True)
            print(f"\n\nCoverage for {flag} tests:\n{' '*(20+len(flag))}\n")
            cov.report()
            cov.html_report(directory=f"htmlcov_{flag}")
            print(f"\nCoverage report generated in 'htmlcov_{flag}' directory")

        # Exit the original pytest run (prevent double execution)
        pytest.exit("Rerunning pytest separately for unit, db, and integration tests")


def wait_daemon_status(
    daemon_manager, target_status, acceptable_states=None, max_wait: int = 10
) -> bool:
    from jobflow_remote.jobs.daemon import DaemonError

    if not acceptable_states:
        acceptable_states = [target_status]

    state = None
    for _i in range(max_wait):
        time.sleep(1)
        # if the state cannot be determined keep waiting
        try:
            state = daemon_manager.check_status()
        except DaemonError:
            continue
        assert state in acceptable_states
        if state == target_status:
            return True
    raise RuntimeError(
        f"The daemon did not reach {target_status.value} within the expected time ({max_wait}). Last state: {state}"
    )


@pytest.fixture(scope="session")
def wait_daemon_started():
    from jobflow_remote.jobs.daemon import DaemonStatus

    return partial(
        wait_daemon_status,
        target_status=DaemonStatus.RUNNING,
        acceptable_states=[DaemonStatus.STARTING, DaemonStatus.RUNNING],
    )


@pytest.fixture(scope="session")
def wait_daemon_stopped():
    from jobflow_remote.jobs.daemon import DaemonStatus

    return partial(
        wait_daemon_status,
        target_status=DaemonStatus.STOPPED,
        acceptable_states=[
            DaemonStatus.STOPPING,
            DaemonStatus.STOPPED,
            DaemonStatus.RUNNING,
            DaemonStatus.PARTIALLY_RUNNING,
        ],
    )


@pytest.fixture(scope="session")
def wait_daemon_shutdown():
    from jobflow_remote.jobs.daemon import DaemonStatus

    acceptable_states = [
        DaemonStatus.STOPPING,
        DaemonStatus.STOPPED,
        DaemonStatus.RUNNING,
        DaemonStatus.PARTIALLY_RUNNING,
        DaemonStatus.SHUT_DOWN,
    ]

    return partial(
        wait_daemon_status,
        target_status=DaemonStatus.SHUT_DOWN,
        acceptable_states=acceptable_states,
    )


def update_project_data(
    update: dict, dict_mods: bool = True, project_file_path: Path = None
):
    from jobflow.utils.dict_mods import apply_mod
    from monty.serialization import dumpfn, loadfn

    from jobflow_remote.config.base import Project

    d = loadfn(project_file_path)

    if dict_mods:
        apply_mod(update, d)
    else:
        d = d | update

    # Validate the Project to get an error in case of invalid file generated,
    # otherwise if the values are wrong the error may be hidden by the
    # runner/daemon
    Project.model_validate(d)

    dumpfn(d, project_file_path)


@contextmanager
def update_project_data_ctx(
    update: dict, dict_mods: bool = True, project_file_path: Path = None
):
    from jobflow_remote.config.manager import ConfigManager

    cm = ConfigManager()
    current_project_data = cm.get_project_data()

    update_project_data(
        update=update, dict_mods=dict_mods, project_file_path=project_file_path
    )
    yield

    cm.dump_project(current_project_data)


@pytest.fixture()
def patch_project_ctx():
    from jobflow_remote.config.manager import ConfigManager

    cm = ConfigManager()
    current_project_data = cm.get_project_data()

    return partial(
        update_project_data_ctx, project_file_path=Path(current_project_data.filepath)
    )


@pytest.fixture()
def patch_project(monkeypatch, request):
    from jobflow_remote.config.manager import ConfigManager

    cm = ConfigManager()
    current_project_data = cm.get_project_data()

    updates = getattr(request, "param", None)

    if updates:
        # case where patch_project is parametrized in the test (with indirect=True)
        # this is useful for the job_controller initialization
        update_project_data(
            updates,
            dict_mods=True,
            project_file_path=Path(current_project_data.filepath),
        )
    # you can always reparametrize inside the test
    yield partial(
        update_project_data, project_file_path=Path(current_project_data.filepath)
    )

    cm.dump_project(current_project_data)


@pytest.fixture()
def remove_jfremote_modules():
    """
    At the end of the test remove the jobflow_remote modules from sys
    so that they are reloaded in the next test.

    Used in case a test modifies the objects in the tests and to prevent
    influencing the other tests.
    """
    import sys

    yield

    for module_name in list(sys.modules.keys()):
        if module_name.startswith("jobflow_remote"):
            try:
                if module_name in sys.modules:
                    del sys.modules[module_name]
            except Exception:
                pass


@pytest.fixture(autouse=True)
def disable_initial_load_plugins(monkeypatch):
    """
    Disable the execution of the initial load_plugins happening at import time
    to avoid that plugins installed in the environment change the CLI.
    """
    from jobflow_remote import SETTINGS

    monkeypatch.setattr(SETTINGS, "cli_load_plugins", False)


def reenable_log_propagation(f):
    def wrapper(*args, **kwargs):
        for logger_dict in args[0].get("loggers", {}).values():
            if not logger_dict.get("propagate", True):
                logger_dict["propagate"] = True
        # setting disable_existing_loggers to False does not seem strictly
        # necessary, but doing it anyway.
        args[0]["disable_existing_loggers"] = False

        return f(*args, **kwargs)

    return wrapper


@pytest.fixture(autouse=True)
def allow_log_propagation_during_dict_config(monkeypatch):
    """
    logging utils in jobflow_remote disable log propagation, preventing
    caplog to properly capture the logs during tests.
    This fixture intercepts the calls to dictConfig and sets propagate=True
    for all the loggers.
    """
    import logging.config

    monkeypatch.setattr(
        logging.config,
        "dictConfig",
        reenable_log_propagation(logging.config.dictConfig),
    )

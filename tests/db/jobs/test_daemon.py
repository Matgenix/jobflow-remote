import os
import time

import pytest


def _check_running_runner_doc(job_controller, runner_info):
    # check that the state in the DB was not changed.
    # do not check dates, as apparently they can be slightly off by few a fraction of a second.
    db_info = job_controller.auxiliary.find_one({"running_runner": {"$exists": True}})[
        "running_runner"
    ]
    for key in db_info:
        if key in ("start_time", "last_pinged"):
            continue
        assert db_info[key] == runner_info[key]


@pytest.fixture()
def pid_file(daemon_manager):
    daemon_manager.pid_filepath.parent.mkdir(parents=True, exist_ok=True)
    daemon_manager.pid_filepath.touch(exist_ok=True)
    yield daemon_manager.pid_filepath
    daemon_manager.pid_filepath.unlink(missing_ok=True)


@pytest.mark.parametrize(
    "single",
    [True, False],
)
def test_start_stop(
    job_controller,
    single,
    daemon_manager,
    wait_daemon_started,
    wait_daemon_shutdown,
    caplog,
) -> None:
    from jobflow import Flow

    from jobflow_remote import submit_flow
    from jobflow_remote.jobs.daemon import DaemonStatus
    from jobflow_remote.jobs.state import JobState
    from jobflow_remote.testing import add

    j = add(1, 5)

    flow = Flow([j])
    submit_flow(flow, worker="test_local_worker")

    assert job_controller.count_jobs(states=JobState.READY) == 1

    assert daemon_manager.check_status() == DaemonStatus.SHUT_DOWN
    assert daemon_manager.start(raise_on_error=True, single=single)
    wait_daemon_started(daemon_manager)

    finished_states = (JobState.REMOTE_ERROR, JobState.FAILED, JobState.COMPLETED)

    for _ in range(20):
        time.sleep(1)
        jobs_info = job_controller.get_jobs_info()
        if all(ji.state in finished_states for ji in jobs_info):
            break

    assert job_controller.count_jobs(states=JobState.COMPLETED) == 1

    processes_info = daemon_manager.get_processes_info()
    expected_nprocs = 2 if single else 5
    assert len(processes_info) == expected_nprocs

    assert daemon_manager.stop(raise_on_error=True, wait=True)
    assert daemon_manager.check_status() == DaemonStatus.STOPPED

    assert daemon_manager.start(raise_on_error=True, single=True)
    if not single:
        warn_msg = (
            "Daemon is STOPPED, but the options single differ from the values used "
            "to activate supervisor. The daemon will start with the initial configurations"
        )
        assert warn_msg in caplog.text

    wait_daemon_started(daemon_manager)
    assert daemon_manager.shut_down(raise_on_error=True)
    wait_daemon_shutdown(daemon_manager)
    assert daemon_manager.check_status() == DaemonStatus.SHUT_DOWN

    assert daemon_manager.start(raise_on_error=True, single=single)
    wait_daemon_started(daemon_manager)
    assert daemon_manager.shut_down(raise_on_error=True, wait=True)
    assert daemon_manager.check_status() == DaemonStatus.SHUT_DOWN

    processes_info = daemon_manager.get_processes_info()
    assert processes_info is None


def test_kill(job_controller, daemon_manager, wait_daemon_started) -> None:
    from jobflow_remote.jobs.daemon import DaemonStatus

    assert daemon_manager.check_status() == DaemonStatus.SHUT_DOWN

    # killing when shut down should not have an effect
    assert daemon_manager.kill(raise_on_error=True)

    assert daemon_manager.start(raise_on_error=True, single=True)
    wait_daemon_started(daemon_manager)

    assert daemon_manager.kill(raise_on_error=True)
    time.sleep(1)
    assert daemon_manager.check_status() == DaemonStatus.STOPPED

    assert daemon_manager.start(raise_on_error=True)
    wait_daemon_started(daemon_manager)
    assert daemon_manager.kill(raise_on_error=True, wait=True)
    assert daemon_manager.check_status() == DaemonStatus.STOPPED


def test_kill_supervisord(job_controller, daemon_manager, wait_daemon_started) -> None:
    import signal
    import time

    from jobflow_remote.jobs.daemon import DaemonStatus

    assert daemon_manager.check_status() == DaemonStatus.SHUT_DOWN
    assert daemon_manager.start(raise_on_error=True, single=True)
    wait_daemon_started(daemon_manager)

    processes_info = daemon_manager.get_processes_info()
    supervisord_pid = processes_info["supervisord"]["pid"]

    # directly kill the supervisord process
    os.kill(supervisord_pid, signal.SIGKILL)
    # also kill all the processes
    for process_dict in processes_info.values():
        os.kill(process_dict["pid"], signal.SIGKILL)
    time.sleep(2)
    assert daemon_manager.check_status() == DaemonStatus.SHUT_DOWN


def test_kill_one_process(job_controller, daemon_manager, wait_daemon_started) -> None:
    import signal
    import time

    from jobflow_remote.jobs.daemon import DaemonStatus

    assert daemon_manager.check_status() == DaemonStatus.SHUT_DOWN
    assert daemon_manager.start(raise_on_error=True, single=False)
    wait_daemon_started(daemon_manager)

    procs_info = daemon_manager.get_processes_info()
    run_jobflow_queue_pid = procs_info["runner_daemon_queue:run_jobflow_queue"]["pid"]

    # directly kill the supervisord process
    os.kill(run_jobflow_queue_pid, signal.SIGKILL)
    time.sleep(1)
    assert daemon_manager.check_status() == DaemonStatus.PARTIALLY_RUNNING


def test_runner_info_auxiliary(
    job_controller, daemon_manager, wait_daemon_started
) -> None:
    import datetime

    from jobflow_remote.jobs.daemon import DaemonStatus

    assert daemon_manager.check_status() == DaemonStatus.SHUT_DOWN
    assert job_controller.get_running_runner() is None
    assert daemon_manager.start(raise_on_error=True, single=False)
    wait_daemon_started(daemon_manager)
    ref_runner_info = daemon_manager._get_runner_info()
    runner_info = job_controller.get_running_runner()
    for key in [
        "hostname",
        "mac_address",
        "user",
        "daemon_dir",
        "project_name",
        "runner_options",
    ]:
        assert ref_runner_info[key] == runner_info[key]
    ref_process_pids = sorted(
        [
            (process, pdict["pid"])
            for process, pdict in ref_runner_info["processes_info"].items()
        ]
    )
    process_pids = sorted(
        [
            (process, pdict["pid"])
            for process, pdict in runner_info["processes_info"].items()
        ]
    )
    assert ref_process_pids == process_pids
    assert isinstance(runner_info["start_time"], datetime.datetime)
    assert isinstance(runner_info["last_pinged"], datetime.datetime)
    assert runner_info["daemon_identifier"] == daemon_manager.get_daemon_identifier()


def test_runner_different_machine(
    daemon_manager, job_controller, caplog, pid_file
) -> None:
    # Test that all the methods will not have effect if in the DB
    # a running_runner is present with a different machine
    from jobflow_remote.jobs.daemon import DaemonStatus, RunningDaemonError

    # set some fake value inside the running_runner document
    runner_info = daemon_manager._get_runner_info()
    runner_info["mac_address"] = "XXXXXXX"
    runner_info["hostname"] = "YYYYYYY"
    job_controller.auxiliary.find_one_and_update(
        {"running_runner": {"$exists": True}}, {"$set": {"running_runner": runner_info}}
    )

    assert daemon_manager.check_status() == DaemonStatus.SHUT_DOWN
    # The pid file is created manually to simulate the case in which the
    # different machine shares the same home folder. The pid file should
    # not be deleted.
    assert daemon_manager.pid_filepath.exists()
    with pytest.raises(
        RunningDaemonError,
        match=r"A daemon runner process associated to this database may be already running",
    ):
        daemon_manager.start(raise_on_error=True, single=False)
    assert daemon_manager.pid_filepath.exists()

    assert not daemon_manager.start(raise_on_error=False, single=False)
    assert daemon_manager.pid_filepath.exists()

    assert daemon_manager.check_status() == DaemonStatus.SHUT_DOWN

    _check_running_runner_doc(job_controller=job_controller, runner_info=runner_info)

    with pytest.raises(
        RunningDaemonError,
        match=r"A daemon runner process associated to this database may be already running",
    ):
        daemon_manager.kill(raise_on_error=True)
    assert daemon_manager.pid_filepath.exists()

    assert not daemon_manager.kill(raise_on_error=False)
    assert daemon_manager.pid_filepath.exists()

    assert daemon_manager.check_status() == DaemonStatus.SHUT_DOWN

    _check_running_runner_doc(job_controller=job_controller, runner_info=runner_info)

    with pytest.raises(
        RunningDaemonError,
        match=r"A daemon runner process associated to this database may be already running",
    ):
        daemon_manager.stop(raise_on_error=True)
    assert daemon_manager.pid_filepath.exists()

    assert not daemon_manager.stop(raise_on_error=False)
    assert daemon_manager.pid_filepath.exists()

    assert daemon_manager.check_status() == DaemonStatus.SHUT_DOWN

    _check_running_runner_doc(job_controller=job_controller, runner_info=runner_info)

    with pytest.raises(
        RunningDaemonError,
        match=r"A daemon runner process associated to this database may be already running",
    ):
        daemon_manager.shut_down(raise_on_error=True)
    assert daemon_manager.pid_filepath.exists()

    assert not daemon_manager.shut_down(raise_on_error=False)
    assert daemon_manager.pid_filepath.exists()

    assert daemon_manager.check_status() == DaemonStatus.SHUT_DOWN

    _check_running_runner_doc(job_controller=job_controller, runner_info=runner_info)

    daemon_manager.clean_files()
    assert not daemon_manager.pid_filepath.exists()


def test_runner_different_machine_skip_doc(
    daemon_manager, job_controller, pid_file
) -> None:
    # Test that disabling the check on the running_runner document has no effect
    # if no daemon is active on the current machine, even if only the hostname differs
    from jobflow_remote.jobs.daemon import DaemonStatus, RunningDaemonError

    runner_info = daemon_manager._get_runner_info()
    runner_info["hostname"] = "YYYYYYY"
    job_controller.auxiliary.find_one_and_update(
        {"running_runner": {"$exists": True}}, {"$set": {"running_runner": runner_info}}
    )

    assert daemon_manager.check_status() == DaemonStatus.SHUT_DOWN

    for method in (daemon_manager.kill, daemon_manager.stop, daemon_manager.shut_down):
        with pytest.raises(
            RunningDaemonError,
            match=r"A daemon runner process associated to this database may be already running",
        ):
            method(raise_on_error=True, enforce_runner_doc=False)

        assert not method(raise_on_error=False, enforce_runner_doc=False)
        assert daemon_manager.pid_filepath.exists()
        assert daemon_manager.check_status() == DaemonStatus.SHUT_DOWN
        _check_running_runner_doc(
            job_controller=job_controller, runner_info=runner_info
        )

    daemon_manager.clean_files()


def test_kill_skip_doc_undetermined_status(
    daemon_manager,
    job_controller,
    monkeypatch,
    wait_daemon_started,
    wait_daemon_stopped,
) -> None:
    # If the status of the daemon cannot be determined (e.g. supervisord is
    # shutting down), kill should proceed bypassing the check on the document
    # as long as the local supervisord process is active.
    from jobflow_remote.jobs.daemon import (
        DaemonError,
        DaemonManager,
        DaemonStatus,
        RunningDaemonError,
    )

    def raise_error(self, raise_on_shutdown=True):
        raise DaemonError("fake error")

    # no local daemon: the check on the document cannot be bypassed
    runner_info = daemon_manager._get_runner_info()
    runner_info["hostname"] = "YYYYYYY"
    job_controller.auxiliary.find_one_and_update(
        {"running_runner": {"$exists": True}}, {"$set": {"running_runner": runner_info}}
    )
    with monkeypatch.context() as m:
        m.setattr(DaemonManager, "check_status", raise_error)
        with pytest.raises(
            RunningDaemonError,
            match=r"A daemon runner process associated to this database may be already running",
        ):
            daemon_manager.kill(raise_on_error=True, enforce_runner_doc=False)
    _check_running_runner_doc(job_controller=job_controller, runner_info=runner_info)

    # local daemon active
    job_controller.clean_running_runner()
    assert daemon_manager.start(raise_on_error=True, single=False)
    wait_daemon_started(daemon_manager)

    # The document has no daemon identifier, as for a runner started with an older
    # version, so the information about the machine is compared.
    runner_info = daemon_manager._get_runner_info()
    runner_info["hostname"] = "YYYYYYY"
    job_controller.auxiliary.find_one_and_update(
        {"running_runner": {"$exists": True}}, {"$set": {"running_runner": runner_info}}
    )

    with monkeypatch.context() as m:
        m.setattr(DaemonManager, "check_status", raise_error)
        # the check is still enforced by default
        with pytest.raises(
            RunningDaemonError,
            match=r"A daemon runner process associated to this database may be already running",
        ):
            daemon_manager.kill(raise_on_error=True)
        _check_running_runner_doc(
            job_controller=job_controller, runner_info=runner_info
        )

        assert daemon_manager.kill(raise_on_error=True, enforce_runner_doc=False)

    # only the hostname differs: the document is cleared
    assert job_controller.get_running_runner() is None
    wait_daemon_stopped(daemon_manager)
    assert daemon_manager.check_status() == DaemonStatus.STOPPED


def test_get_running_runner_differences(
    daemon_manager, job_controller, monkeypatch
) -> None:
    from jobflow_remote.jobs.daemon import RUNNER_IDENTITY_FIELDS

    # the information of a runner started from this machine, as start() stores it
    runner_info = daemon_manager._get_runner_info()
    assert daemon_manager.get_running_runner_differences(runner_info) == []

    # each field changed alone is the only one reported
    for field in RUNNER_IDENTITY_FIELDS:
        claim = {**runner_info, field: "XXXXXXX"}
        assert daemon_manager.get_running_runner_differences(claim) == [field]

    # the other fields, MAC address included, are not compared
    claim = {**runner_info, "mac_address": "XXXXXXX", "start_time": None}
    assert daemon_manager.get_running_runner_differences(claim) == []

    # a missing field counts as different
    claim = {k: v for k, v in runner_info.items() if k != "user"}
    assert daemon_manager.get_running_runner_differences(claim) == ["user"]

    # neither supervisord nor the runner document's lock are needed
    def fail(*args, **kwargs):
        raise AssertionError("supervisord should not be contacted")

    monkeypatch.setattr(daemon_manager, "get_processes_info", fail)
    monkeypatch.setattr(daemon_manager, "get_interface", fail)
    job_controller.auxiliary.find_one_and_update(
        {"running_runner": {"$exists": True}}, {"$set": {"running_runner": runner_info}}
    )
    with daemon_manager.lock_runner_doc():
        running_runner = job_controller.get_running_runner()
        assert daemon_manager.get_running_runner_differences(running_runner) == []

    # an identifier in the claim is ignored, unless asked for
    from jobflow_remote.jobs.daemon import DaemonManager

    claim = {
        **runner_info,
        "daemon_identifier": DaemonManager._generate_daemon_identifier(),
    }
    assert daemon_manager.get_running_runner_differences(claim) == []
    # without a local supervisord the identifier cannot be verified and the
    # fields are compared
    assert (
        daemon_manager.get_running_runner_differences(claim, check_identifier=True)
        == []
    )
    claim["hostname"] = "XXXXXXX"
    assert daemon_manager.get_running_runner_differences(
        claim, check_identifier=True
    ) == ["hostname"]


def test_stale_pid_file_inaccessible_process(
    daemon_manager, pid_file, monkeypatch, caplog
) -> None:
    # A stale pid file, whose pid now belongs to a process of another user
    # that cannot be inspected (e.g. on macOS), is not a running supervisord.
    import psutil

    from jobflow_remote.jobs.daemon import DaemonStatus

    class InaccessibleProcess:
        def __init__(self, pid=None) -> None:
            self.pid = pid

        def cmdline(self):
            raise psutil.AccessDenied(self.pid)

        def username(self):
            raise psutil.AccessDenied(self.pid)

    pid_file.write_text("12345")
    monkeypatch.setattr(psutil, "Process", InaccessibleProcess)

    assert not daemon_manager.check_supervisord_process()
    assert daemon_manager.check_status() == DaemonStatus.SHUT_DOWN
    assert "pid 12345 belongs to a process that cannot be accessed" in caplog.text


def test_stop_restart_diff(daemon_manager, caplog, wait_daemon_started):
    from jobflow_remote.jobs.daemon import DaemonStatus

    assert daemon_manager.check_status() == DaemonStatus.SHUT_DOWN
    assert daemon_manager.start(raise_on_error=True, single=False)
    wait_daemon_started(daemon_manager)

    assert daemon_manager.stop(raise_on_error=True, wait=True)
    assert daemon_manager.check_status() == DaemonStatus.STOPPED

    assert daemon_manager.start(raise_on_error=True, single=False)
    wait_daemon_started(daemon_manager)
    assert caplog.text == ""

    assert daemon_manager.stop(raise_on_error=True, wait=True)
    assert daemon_manager.check_status() == DaemonStatus.STOPPED

    assert daemon_manager.start(raise_on_error=True, single=True, log_level="debug")
    wait_daemon_started(daemon_manager)
    assert (
        "Daemon is STOPPED, but the options single, log_level differ from the values used to activate supervisor"
        in caplog.text
    )
    assert daemon_manager.check_status() == DaemonStatus.RUNNING


def test_missing_running_runner_doc(
    daemon_manager,
    job_controller,
    wait_daemon_started,
    wait_daemon_stopped,
    wait_daemon_shutdown,
):
    from jobflow_remote.jobs.daemon import DaemonStatus

    # remove the running_runner document
    assert (
        job_controller.auxiliary.delete_one(
            {"running_runner": {"$exists": True}}
        ).deleted_count
        == 1
    )

    error = (
        "No daemon runner document.\nThe auxiliary collection does"
        " not contain information about running daemon. Your database was "
        "likely set up or reset using an old version of Jobflow Remote. You can "
        'upgrade the database using the command "jf admin upgrade"'
    )

    # the runner cannot start
    with pytest.raises(ValueError, match=error):
        daemon_manager.start(raise_on_error=True, single=False)

    # recreate the document
    job_controller.reset()

    assert daemon_manager.check_status() == DaemonStatus.SHUT_DOWN

    assert daemon_manager.start(raise_on_error=True, single=False)
    wait_daemon_started(daemon_manager)

    # remove the running_runner document
    assert (
        job_controller.auxiliary.delete_one(
            {"running_runner": {"$exists": True}}
        ).deleted_count
        == 1
    )

    # the runner cannot be restarted, and is left running
    with pytest.raises(ValueError, match=error):
        daemon_manager.restart(raise_on_error=True)
    assert daemon_manager.check_status() == DaemonStatus.RUNNING

    # daemon can be stopped
    daemon_manager.stop(raise_on_error=True)
    wait_daemon_stopped(daemon_manager)

    assert daemon_manager.check_status() == DaemonStatus.STOPPED

    # daemon can be killed
    assert daemon_manager.kill(raise_on_error=True)

    # daemon can be shut-down
    daemon_manager.shut_down(raise_on_error=True)
    wait_daemon_shutdown(daemon_manager)

    assert daemon_manager.check_status() == DaemonStatus.SHUT_DOWN

    # still cannot start
    with pytest.raises(ValueError, match=error):
        daemon_manager.start(raise_on_error=True, single=False)


def test_restart(job_controller, daemon_manager, wait_daemon_started):
    from jobflow_remote.jobs.daemon import DaemonStatus

    assert not daemon_manager.restart(raise_on_error=False)
    assert daemon_manager.start()
    wait_daemon_started(daemon_manager)
    assert daemon_manager.restart(raise_on_error=True)

    assert daemon_manager.check_status() == DaemonStatus.RUNNING


def test_restart_num_procs(job_controller, daemon_manager, wait_daemon_started):
    # the number of processes is preserved when restarting
    from jobflow_remote.jobs.daemon import DaemonStatus

    assert daemon_manager.start(
        raise_on_error=True, single=False, num_procs_transfer=2, num_procs_complete=3
    )
    wait_daemon_started(daemon_manager)
    processes_before = set(daemon_manager.get_processes_info())
    assert "runner_daemon_transfer:run_jobflow_transfer1" in processes_before
    assert "runner_daemon_complete:run_jobflow_complete2" in processes_before

    assert daemon_manager.restart(raise_on_error=True)
    assert daemon_manager.check_status() == DaemonStatus.RUNNING
    assert set(daemon_manager.get_processes_info()) == processes_before


@pytest.mark.parametrize(
    "config",
    [
        {
            "single": True,
            "num_procs_transfer": 1,
            "num_procs_complete": 1,
            "log_level": "debug",
            "nodaemon": False,
            "connect_interactive": True,
        },
        {
            "single": False,
            "num_procs_transfer": 3,
            "num_procs_complete": 2,
            "log_level": "info",
            "nodaemon": True,
            "connect_interactive": False,
        },
        {
            "single": False,
            "num_procs_transfer": 1,
            "num_procs_complete": 4,
            "log_level": "warning",
            "nodaemon": False,
            "connect_interactive": False,
        },
    ],
)
def test_parse_config_file(daemon_manager, config):
    os.makedirs(daemon_manager.daemon_dir, exist_ok=True)
    daemon_manager.write_config(**config)
    assert daemon_manager.parse_config_file() == config


def _set_running_runner_doc(job_controller, runner_info):
    job_controller.auxiliary.find_one_and_update(
        {"running_runner": {"$exists": True}}, {"$set": {"running_runner": runner_info}}
    )


def test_daemon_identifier(
    job_controller, daemon_manager, monkeypatch, wait_daemon_started
) -> None:
    import stat
    from types import SimpleNamespace
    from xmlrpc.client import Fault

    from jobflow_remote.jobs.daemon import DAEMON_IDENTIFIER_PREFIX, DaemonManager

    assert daemon_manager.get_daemon_identifier() is None

    assert daemon_manager.start(raise_on_error=True, single=False)
    wait_daemon_started(daemon_manager)

    identifier = job_controller.get_running_runner()["daemon_identifier"]
    assert identifier.startswith(DAEMON_IDENTIFIER_PREFIX)
    assert daemon_manager.get_daemon_identifier() == identifier

    # the configuration file contains the identifier and is readable only by the user
    assert f"identifier={identifier}" in daemon_manager.conf_filepath.read_text()
    assert stat.S_IMODE(daemon_manager.conf_filepath.stat().st_mode) == 0o600

    # stdout and stderr of the processes are in the log folder
    log_files = {p.name for p in daemon_manager.processes_log_dir.iterdir()}
    for program in ("checkout", "transfer", "queue", "complete"):
        assert f"runner_daemon_{program}_0.out" in log_files
        assert f"runner_daemon_{program}_0.err" in log_files

    # if the identifier cannot be retrieved (e.g. supervisord is shutting down)
    # it is not available
    def fake_interface(self):
        def raise_fault():
            raise Fault(6, "SHUTDOWN_STATE")

        return SimpleNamespace(
            supervisor=SimpleNamespace(getIdentification=raise_fault)
        )

    with monkeypatch.context() as m:
        m.setattr(DaemonManager, "get_interface", fake_interface)
        assert daemon_manager.get_daemon_identifier() is None

    # starting the processes of the active supervisord keeps the identifier
    assert daemon_manager.stop(raise_on_error=True, wait=True)
    assert job_controller.get_running_runner() is None
    assert daemon_manager.start(raise_on_error=True, single=False)
    wait_daemon_started(daemon_manager)
    assert job_controller.get_running_runner()["daemon_identifier"] == identifier

    # starting a new supervisord generates a new identifier
    assert daemon_manager.shut_down(raise_on_error=True, wait=True)
    assert daemon_manager.start(raise_on_error=True, single=False)
    wait_daemon_started(daemon_manager)
    new_identifier = job_controller.get_running_runner()["daemon_identifier"]
    assert new_identifier.startswith(DAEMON_IDENTIFIER_PREFIX)
    assert new_identifier != identifier
    assert daemon_manager.get_daemon_identifier() == new_identifier


@pytest.mark.parametrize("method", ["stop", "kill", "shut_down"])
def test_identifier_hostname_changed(
    method, job_controller, daemon_manager, wait_daemon_started
) -> None:
    # If the identifier of the local supervisord matches the one in the DB the
    # local runner is the one in the DB, even if the hostname changed.
    assert daemon_manager.start(raise_on_error=True, single=False)
    wait_daemon_started(daemon_manager)

    runner_info = job_controller.get_running_runner()
    runner_info["hostname"] = "YYYYYYY"
    _set_running_runner_doc(job_controller, runner_info)

    assert daemon_manager.check_matching_runner() is None
    # the differences agree with the check only if the identifier is compared
    assert daemon_manager.get_running_runner_differences(runner_info) == ["hostname"]
    assert (
        daemon_manager.get_running_runner_differences(
            runner_info, check_identifier=True
        )
        == []
    )
    assert getattr(daemon_manager, method)(raise_on_error=True, wait=True)
    assert job_controller.get_running_runner() is None


def test_identifier_mismatch(
    job_controller, daemon_manager, wait_daemon_started
) -> None:
    # If the identifier of the local supervisord differs from the one in the DB,
    # the runner in the DB is a different one, even if all the other information
    # matches.
    from jobflow_remote.jobs.daemon import DaemonStatus, RunningDaemonError

    assert daemon_manager.start(raise_on_error=True, single=False)
    wait_daemon_started(daemon_manager)
    local_identifier = daemon_manager.get_daemon_identifier()

    runner_info = job_controller.get_running_runner()
    runner_info["daemon_identifier"] = "jfr-another-identifier"
    _set_running_runner_doc(job_controller, runner_info)

    error_match = r"managed by another supervisord process: jfr-another-identifier"
    doc_error = daemon_manager.check_matching_runner()
    assert "managed by another supervisord process" in doc_error
    assert local_identifier in doc_error
    assert daemon_manager.get_running_runner_differences(runner_info) == []
    assert daemon_manager.get_running_runner_differences(
        runner_info, check_identifier=True
    ) == ["daemon_identifier"]
    other_info = {**runner_info, "hostname": "YYYYYYY"}
    assert daemon_manager.get_running_runner_differences(
        other_info, check_identifier=True
    ) == ["daemon_identifier", "hostname"]

    for method in (
        daemon_manager.stop,
        daemon_manager.kill,
        daemon_manager.shut_down,
        daemon_manager.restart,
    ):
        with pytest.raises(RunningDaemonError, match=error_match):
            method(raise_on_error=True)
        assert daemon_manager.check_status() == DaemonStatus.RUNNING
        _check_running_runner_doc(
            job_controller=job_controller, runner_info=runner_info
        )

    # skipping the check acts on the local runner, but leaves the document untouched
    assert daemon_manager.shut_down(
        raise_on_error=True, wait=True, enforce_runner_doc=False
    )
    assert daemon_manager.check_status() == DaemonStatus.SHUT_DOWN
    _check_running_runner_doc(job_controller=job_controller, runner_info=runner_info)


def test_identifier_no_local_supervisord(
    job_controller, daemon_manager, pid_file
) -> None:
    # Simulate another machine sharing the same home (e.g. a different login node
    # of a cluster): the pid file and the configuration file with the identifier
    # in the DB are present, but supervisord is not active on the current machine.
    # The identifier cannot be verified and the hostname is compared.
    from jobflow_remote.jobs.daemon import (
        DaemonManager,
        DaemonStatus,
        RunningDaemonError,
    )

    identifier = DaemonManager._generate_daemon_identifier()
    daemon_manager.write_config(identifier=identifier)
    assert identifier in daemon_manager.conf_filepath.read_text()

    runner_info = daemon_manager._get_runner_info(daemon_identifier=identifier)
    runner_info["hostname"] = "YYYYYYY"
    _set_running_runner_doc(job_controller, runner_info)

    assert daemon_manager.check_status() == DaemonStatus.SHUT_DOWN
    assert daemon_manager.get_daemon_identifier() is None
    assert daemon_manager.get_running_runner_differences(
        runner_info, check_identifier=True
    ) == ["hostname"]

    error_match = r"active on another machine: YYYYYYY"
    with pytest.raises(RunningDaemonError, match=error_match):
        daemon_manager.start(raise_on_error=True, single=False)
    for method in (daemon_manager.kill, daemon_manager.stop, daemon_manager.shut_down):
        with pytest.raises(RunningDaemonError, match=error_match):
            method(raise_on_error=True, enforce_runner_doc=False)
        assert daemon_manager.check_status() == DaemonStatus.SHUT_DOWN
        assert daemon_manager.pid_filepath.exists()
        _check_running_runner_doc(
            job_controller=job_controller, runner_info=runner_info
        )

    # if the hostname matches (e.g. the machine was switched off while the runner
    # was active), the runner in the DB is considered the local one.
    runner_info["hostname"] = daemon_manager._get_runner_info()["hostname"]
    _set_running_runner_doc(job_controller, runner_info)
    assert daemon_manager.check_matching_runner() is None


def test_identifier_default_local_supervisord(
    job_controller, daemon_manager, wait_daemon_started
) -> None:
    # A supervisord started with an older version has the default identifier.
    # The information about the machine is compared in that case.
    from jobflow_remote.jobs.daemon import DaemonManager

    assert (
        daemon_manager.start_supervisord(single=False, identifier="supervisor") is None
    )
    wait_daemon_started(daemon_manager)
    assert daemon_manager.get_daemon_identifier() is None

    # the DB contains an identifier
    runner_info = daemon_manager._get_runner_info(
        daemon_identifier=DaemonManager._generate_daemon_identifier()
    )
    _set_running_runner_doc(job_controller, runner_info)
    assert daemon_manager.check_matching_runner() is None

    runner_info["hostname"] = "YYYYYYY"
    _set_running_runner_doc(job_controller, runner_info)
    assert "active on another machine" in daemon_manager.check_matching_runner()

    # the document was written by an older version, without identifier
    runner_info = daemon_manager._get_runner_info()
    runner_info.pop("daemon_identifier")
    _set_running_runner_doc(job_controller, runner_info)
    assert daemon_manager.check_matching_runner() is None

    assert daemon_manager.shut_down(raise_on_error=True, wait=True)
    assert job_controller.get_running_runner() is None


@pytest.mark.parametrize("other_identifier", [True, False])
def test_shut_down_stopped_daemon_mismatch(
    other_identifier, job_controller, daemon_manager, wait_daemon_started
) -> None:
    # The local daemon is stopped and supervisord is still active, while a runner
    # is started on another machine. The local daemon cannot be started again,
    # but supervisord can be shut down, leaving the document untouched.
    from jobflow_remote.jobs.daemon import (
        DaemonManager,
        DaemonStatus,
        RunningDaemonError,
    )

    assert daemon_manager.start(raise_on_error=True, single=False)
    wait_daemon_started(daemon_manager)
    assert daemon_manager.stop(raise_on_error=True, wait=True)
    assert daemon_manager.check_status() == DaemonStatus.STOPPED
    assert job_controller.get_running_runner() is None

    # Without the identifier only the hostname differs. The document should not
    # be cleared anyway, since the hostname change is not explicitly confirmed.
    daemon_identifier = (
        DaemonManager._generate_daemon_identifier() if other_identifier else None
    )
    runner_info = daemon_manager._get_runner_info(daemon_identifier=daemon_identifier)
    runner_info["hostname"] = "YYYYYYY"
    _set_running_runner_doc(job_controller, runner_info)

    error_match = r"active on another machine: YYYYYYY"
    with pytest.raises(RunningDaemonError, match=error_match):
        daemon_manager.start(raise_on_error=True, single=False)
    with pytest.raises(RunningDaemonError, match=error_match):
        daemon_manager.kill(raise_on_error=True)
    assert daemon_manager.check_status() == DaemonStatus.STOPPED

    assert daemon_manager.shut_down(raise_on_error=True, wait=True)
    assert daemon_manager.check_status() == DaemonStatus.SHUT_DOWN
    _check_running_runner_doc(job_controller=job_controller, runner_info=runner_info)

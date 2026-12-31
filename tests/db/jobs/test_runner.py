import pytest


def test_upload_cleanup_error(job_controller, runner, monkeypatch):
    from pathlib import Path

    from jobflow import Flow

    from jobflow_remote import submit_flow
    from jobflow_remote.jobs.state import JobState
    from jobflow_remote.remote.host.local import LocalHost
    from jobflow_remote.testing import add

    j1 = add(1, 2)
    flow = Flow([j1])

    submit_flow(flow, worker="test_local_worker")

    assert runner.run_one_job(max_seconds=10, job_id=[j1.uuid, j1.index])
    j1_info = job_controller.get_job_info(job_id=j1.uuid, job_index=j1.index)
    j1_path = Path(j1_info.run_dir)
    assert j1_info.state == JobState.COMPLETED

    assert set(job_controller.rerun_jobs(job_ids=(j1.uuid, j1.index), force=True)) == {
        j1_info.db_id
    }
    assert j1_path.exists()

    check_file_j1 = j1_path / "test_test.json"
    check_file_j1.touch(exist_ok=True)
    assert check_file_j1.exists()

    # remove the jfremote_in.json and check that the remove fails
    jfremote_in = j1_path / "jfremote_in.json"
    jfremote_in.unlink(missing_ok=True)

    assert runner.run_one_job(max_seconds=10, job_id=[j1.uuid, j1.index])
    j1_info = job_controller.get_job_info(job_id=j1.uuid, job_index=j1.index)
    assert j1_info.state == JobState.REMOTE_ERROR

    # since it fails immediately, step attempts is left to zero
    assert j1_info.remote.step_attempts == 0
    assert (
        "Error while performing cleanup of the run_dir folder for job 1"
        in j1_info.remote.error
    )
    assert (
        f"Could not delete folder {j1_info.run_dir} since it may not contain a jobflow-remote execution."
        in j1_info.remote.error
    )

    # rerun the job create again the file and mock to have it failed in a different way
    job_controller.rerun_job(db_id="1")
    jfremote_in.touch(exist_ok=True)

    def raise_rmtree(*args, **kwargs):
        raise RuntimeError("FAKE ERROR")

    with monkeypatch.context() as m:
        m.setattr(LocalHost, "rmtree", raise_rmtree)
        m.setattr(runner.runner_options, "max_step_attempts", 2)
        assert runner.run_one_job(max_seconds=20, job_id=[j1.uuid, j1.index])

    j1_info = job_controller.get_job_info(job_id=j1.uuid, job_index=j1.index)
    assert j1_info.state == JobState.REMOTE_ERROR
    assert j1_info.remote.step_attempts == 2
    assert (
        "Error while performing cleanup of the run_dir folder for job 1"
        in j1_info.remote.error
    )
    assert "FAKE ERROR" in j1_info.remote.error


def test_delay_download(job_controller, runner, monkeypatch, one_job):
    from datetime import datetime, timezone

    from jobflow_remote.jobs.state import JobState

    j = one_job.jobs[0]
    # since this is a local worker the state after RUNNING is DOWNLOADED, not RUN_FINISHED
    with monkeypatch.context() as m:
        m.setattr(runner.workers["test_local_worker"], "delay_download", 5)
        assert runner.run_one_job(
            max_seconds=10, job_id=[j.uuid, j.index], target_state=JobState.DOWNLOADED
        )
    j_info = job_controller.get_job_info(job_id=j.uuid, job_index=j.index)
    assert j_info.remote.retry_time_limit is not None
    assert j_info.remote.retry_time_limit.replace(tzinfo=timezone.utc) > datetime.now(
        timezone.utc
    )

    # verify that it can properly complete after waiting
    assert runner.run_one_job(max_seconds=20, job_id=[j.uuid, j.index])


@pytest.mark.parametrize(
    ("queue_state", "reason"), [("FAILED", "OutOfMemoryError"), ("DONE", None)]
)
def test_queue_state_reason(
    job_controller, runner, monkeypatch, one_job, queue_state, reason
):
    from qtoolkit.core.data_objects import QJob, QState

    from jobflow_remote.jobs.state import JobState
    from jobflow_remote.remote.queue import QueueManager

    job_controller.set_job_doc_properties(
        {"state": JobState.RUNNING.value, "remote.process_id": "1"}, db_id="1"
    )

    qjob = QJob(job_id="1", state=QState(queue_state))
    qjob.state_reason = "OutOfMemoryError"
    monkeypatch.setattr(QueueManager, "get_jobs_list", lambda *a, **k: [qjob])
    runner.check_run_status()
    job_info = job_controller.get_job_info(db_id="1")
    assert job_info.state == JobState.DOWNLOADED
    assert job_info.remote.queue_state_reason == reason

    job_controller.rerun_job(db_id="1", force=True)
    assert job_controller.get_job_info(db_id="1").remote.queue_state_reason is None


def test_ping_runner_runner(job_controller, runner, monkeypatch, caplog):
    from datetime import datetime

    pinged_succeed, runner_pings = job_controller.ping_running_runner()
    assert not pinged_succeed
    runner.ping_running_runner()
    # check that the ping does not create the document
    assert job_controller.get_running_runner() is None
    # the runner pings are created (only one, because the runner
    # will not ping the first time runner.ping_running_runner() is called)
    assert len(runner_pings) == 1

    # create a fake running runner document
    t0 = datetime.now()
    job_controller.auxiliary.find_one_and_update(
        {"running_runner": {"$exists": True}},
        {"$set": {"running_runner": {"last_pinged": t0}}},
    )
    # Here there could be a small difference in timings, even if the runner is not started
    assert (
        abs((job_controller.get_running_runner()["last_pinged"] - t0).total_seconds())
        < 0.1
    )
    with monkeypatch.context() as m:
        m.setattr(runner.runner_options, "delay_ping_db", 3)
        runner.run(ticks=5)

    assert (
        abs((job_controller.get_running_runner()["last_pinged"] - t0).total_seconds())
        > 2
    )


def test_resolve_references(job_controller, runner):
    from jobflow import Flow

    from jobflow_remote import submit_flow
    from jobflow_remote.testing import add, no_resolve

    j1 = add(1, 2)
    j2 = no_resolve(j1.output)
    flow = Flow([j1, j2])

    submit_flow(flow, worker="test_local_worker")

    runner.run_all_jobs(max_seconds=20)

    # verify that the output is the output reference and not directly the output
    # of the previous job. Since j2 has resolve_references=False in the JobConfig
    # the reference should not be resolved.
    job_controller.jobstore.connect()
    out_docs = list(job_controller.jobstore.docs_store.query({"uuid": j2.uuid}))
    assert len(out_docs) == 1
    out_doc = out_docs[0]
    assert isinstance(out_doc["output"], dict)
    assert out_doc["output"]["@class"] == "OutputReference"
    assert out_doc["output"]["uuid"] == j1.uuid


@pytest.mark.requires_jobflow("0.4.0")
def test_resolve_references_both(job_controller, runner):
    from jobflow import Flow

    from jobflow_remote import submit_flow
    from jobflow_remote.jobs.state import JobState
    from jobflow_remote.testing import add, resolve_both

    j1 = add(1, 2)
    j2 = resolve_both(j1.output)
    flow = Flow([j1, j2])

    submit_flow(flow, worker="test_local_worker")

    runner.run_all_jobs(max_seconds=20)

    assert job_controller.get_job_info(job_id=j2.uuid).state == JobState.COMPLETED

    # Since j2 has resolve_references="both" in the JobConfig, the job should
    # receive a ResolvedReference with both the reference and its value.
    output = job_controller.jobstore.get_output(j2.uuid)
    assert output == {"type": "ResolvedReference", "uuid": j1.uuid, "value": 3}


def test_optional_store(job_controller, runner, two_flows_four_jobs):
    # test that the jobs will run in different stores and that
    # references are correctly resolved within a Flow.
    job_controller.set_flow_store(
        store="other_jobstore", flow_id=two_flows_four_jobs[0].uuid
    )
    runner.run_all_jobs(max_seconds=30)

    std_js = job_controller.jobstore
    assert std_js.get_output(two_flows_four_jobs[1][0].uuid)
    assert std_js.get_output(two_flows_four_jobs[1][1].uuid)
    with pytest.raises(
        ValueError, match=f".*UUID: {two_flows_four_jobs[0][0].uuid} has no outputs.*"
    ):
        std_js.get_output(two_flows_four_jobs[0][0].uuid)
    with pytest.raises(
        ValueError, match=f".*UUID: {two_flows_four_jobs[0][1].uuid} has no outputs.*"
    ):
        std_js.get_output(two_flows_four_jobs[0][1].uuid)

    opt_js = job_controller.optional_jobstores["other_jobstore"]
    assert opt_js.get_output(two_flows_four_jobs[0][0].uuid)
    assert opt_js.get_output(two_flows_four_jobs[0][1].uuid)
    with pytest.raises(
        ValueError, match=f".*UUID: {two_flows_four_jobs[1][0].uuid} has no outputs.*"
    ):
        opt_js.get_output(two_flows_four_jobs[1][0].uuid)
    with pytest.raises(
        ValueError, match=f".*UUID: {two_flows_four_jobs[1][1].uuid} has no outputs.*"
    ):
        opt_js.get_output(two_flows_four_jobs[1][1].uuid)

    assert (
        runner._cached_jobstores[two_flows_four_jobs[0].uuid].docs_store.collection_name
        == "other_docs"
    )
    assert (
        runner._cached_jobstores[two_flows_four_jobs[1].uuid].docs_store.collection_name
        == "docs"
    )
    assert len(runner._cached_jobstores) == 2


def test_cloud_worker(
    cloud_worker, job_controller, runner, s3_storage, monkeypatch, caplog
):
    from jobflow import Flow
    from qtoolkit.core.data_objects import (
        QCloudResources,
        QJob,
        QState,
        SubmissionResult,
        SubmissionStatus,
    )

    from jobflow_remote import submit_flow
    from jobflow_remote.jobs.state import JobState
    from jobflow_remote.remote.api_queue import APIQueueManager
    from jobflow_remote.utils.examples import read_file, write_file

    # the second job reads a file from the folder of the first one
    j1 = write_file("hello")
    j2 = read_file(j1.output)
    submit_flow(
        Flow([j1, j2]),
        worker="test_cloud_worker",
        resources=QCloudResources(vcpus=2, memory=4096),
    )

    runner.run_all_jobs(max_seconds=30)
    assert job_controller.count_jobs(states=JobState.COMPLETED) == 2
    assert job_controller.get_job_output(job_id=j2.uuid) == "hello"
    job_info = job_controller.get_job_info(job_id=j1.uuid)
    assert "shared.txt" in s3_storage.listdir(job_info.run_dir)
    # the Runner does not look for the queue files
    assert "queue.out" not in caplog.text
    with pytest.raises(TypeError, match="does not have a host"):
        runner.get_host("test_cloud_worker")

    # the scheduler can put a running job in the queue again
    job_controller.set_job_state(JobState.RUNNING, job_id=j1.uuid)
    qjob = QJob(job_id=job_info.remote.process_id, state=QState.QUEUED)
    monkeypatch.setattr(APIQueueManager, "get_jobs_list", lambda *a, **k: [qjob])
    runner.check_run_status()
    assert job_controller.get_job_info(job_id=j1.uuid).state == JobState.SUBMITTED

    # in a rerun that keeps the files only the output file is deleted
    job_controller.rerun_job(job_id=j2.uuid, force=True, delete_files=False)
    runner.checkout()
    runner.advance_state([JobState.CHECKED_OUT.value])
    files = s3_storage.listdir(job_controller.get_job_info(job_id=j2.uuid).run_dir)
    assert "jfremote_out.json" not in files
    assert "remote_job_data.json" in files

    # the job may have been submitted, so the submission is not repeated
    result = SubmissionResult(status=SubmissionStatus.JOB_ID_UNKNOWN)
    monkeypatch.setattr(APIQueueManager, "submit", lambda *a, **k: result)
    runner.advance_state([JobState.UPLOADED.value])
    job_info = job_controller.get_job_info(job_id=j2.uuid)
    assert job_info.state == JobState.REMOTE_ERROR
    assert f"Job name: read_file, run_dir: {job_info.run_dir}" in job_info.remote.error


def test_unsupported_resources(cloud_worker, job_controller, runner):
    from qtoolkit.core.data_objects import QCloudResources, QResources

    from jobflow_remote import submit_flow
    from jobflow_remote.jobs.state import JobState
    from jobflow_remote.testing import add

    for worker, resources in (
        ("test_local_worker", QCloudResources(vcpus=2)),
        ("test_cloud_worker", QResources(processes=2)),
    ):
        job = add(1, 2)
        submit_flow(job, worker=worker, resources=resources)
        assert runner.run_one_job(max_seconds=10, job_id=[job.uuid, job.index])

        job_info = job_controller.get_job_info(job_id=job.uuid)
        assert job_info.state == JobState.REMOTE_ERROR
        # it is not retried
        assert job_info.remote.step_attempts == 0
        error = f"does not support {type(resources).__name__} resources"
        assert error in job_info.remote.error


@pytest.mark.parametrize("seen_running", [True, False])
def test_batch_process_times(job_controller, runner, seen_running) -> None:
    """
    Test the state and the times of a batch process from the queue to its end.

    If seen_running is False the process starts and ends between two checks of
    the runner, e.g. because the runner was stopped.
    """
    from datetime import datetime, timedelta, timezone
    from pathlib import Path
    from types import SimpleNamespace

    from monty.serialization import dumpfn

    from jobflow_remote.jobs.data import BATCH_INFO_FILENAME
    from jobflow_remote.jobs.state import BatchState
    from jobflow_remote.remote.data import get_job_path
    from jobflow_remote.utils.data import suuid

    worker_name = "test_local_batch_worker"
    worker = runner.get_worker(worker_name)
    batch_uid = suuid()
    job_controller.add_batch_process("1234", batch_uid, worker_name)

    def update(queued: bool):
        jobs = [SimpleNamespace(job_id="1234")] if queued else []
        queue_manager = SimpleNamespace(get_jobs_list=lambda **_: jobs)
        in_queue = runner.batch_update_status(
            runner.batch_workers[worker_name], queue_manager, worker_name, worker, []
        )
        return in_queue, job_controller.get_batches(batch_uid=batch_uid)[0]

    # pending: listed by the scheduler, but its file is not there yet.
    # It should still be returned, since it counts for max_jobs.
    in_queue, batch = update(queued=True)
    assert in_queue == ["1234"]
    assert batch.batch_state == BatchState.SUBMITTED
    assert batch.start_time is None

    # MongoDB keeps the milliseconds
    start = datetime(2026, 12, 1, 8, 0, 0, 123000, tzinfo=timezone.utc)
    end = start + timedelta(hours=1)
    batch_dir = Path(get_job_path(batch_uid, None, worker.batch.work_dir))
    batch_dir.mkdir(parents=True)
    dumpfn({"start_time": start}, batch_dir / BATCH_INFO_FILENAME)
    if seen_running:
        in_queue, batch = update(queued=True)
        assert in_queue == ["1234"]
        assert batch.batch_state == BatchState.RUNNING
        assert batch.start_time.replace(tzinfo=timezone.utc) == start

    dumpfn({"start_time": start, "end_time": end}, batch_dir / BATCH_INFO_FILENAME)
    in_queue, batch = update(queued=False)
    assert in_queue == []
    assert batch.batch_state == BatchState.FINISHED
    assert batch.start_time.replace(tzinfo=timezone.utc) == start
    assert batch.end_time.replace(tzinfo=timezone.utc) == end


def test_batch_running_jobs_not_read(job_controller, runner, monkeypatch) -> None:
    """
    Test the update of a batch worker when its running jobs cannot be listed.

    A process that ended should be set as finished only when they can, along with
    the state of its jobs, since the finished processes are not checked again.
    The other processes should be updated and submitted as usual.
    """
    from datetime import datetime, timezone
    from pathlib import Path
    from types import SimpleNamespace

    from jobflow import Flow
    from monty.serialization import dumpfn
    from qtoolkit.core.data_objects import SubmissionStatus

    from jobflow_remote import submit_flow
    from jobflow_remote.jobs.data import BATCH_INFO_FILENAME
    from jobflow_remote.jobs.state import BatchState, JobState
    from jobflow_remote.remote.data import get_job_path
    from jobflow_remote.testing import add
    from jobflow_remote.utils.data import suuid

    worker_name = "test_local_batch_worker"
    batch_manager = runner.batch_workers[worker_name]
    batch_manager._init_files_dir()

    # one job executed by a process that ends, two waiting for a process
    jobs = [add(1, 2) for _ in range(3)]
    for job in jobs:
        submit_flow(Flow([job]), worker=worker_name)
    job_controller.jobs.update_many(
        {}, {"$set": {"state": JobState.BATCH_SUBMITTED.value}}
    )
    ended_uid, started_uid = suuid(), suuid()
    job_controller.add_batch_process("1", ended_uid, worker_name)
    job = jobs[0]
    (batch_manager.running_dir / f"{job.uuid}_{job.index}_{ended_uid}").touch()

    # the processes in the simulated queue
    queue = ["1"]

    def submit(**_):
        queue.append(str(len(queue) + 10))
        return SimpleNamespace(status=SubmissionStatus.SUCCESSFUL, job_id=queue[-1])

    queue_manager = SimpleNamespace(
        get_jobs_list=lambda **_: [SimpleNamespace(job_id=pid) for pid in queue],
        submit=submit,
    )
    monkeypatch.setattr(runner, "get_queue_manager", lambda _: queue_manager)

    def get_states():
        batch = job_controller.get_batches(batch_uid=ended_uid)[0]
        job_info = job_controller.get_job_info(job_id=job.uuid, job_index=job.index)
        return batch.batch_state, job_info.state

    runner.update_batch_jobs(submit=False)
    assert get_states() == (BatchState.SUBMITTED, JobState.BATCH_RUNNING)

    # the first process is killed and another one starts, but the running jobs
    # cannot be listed at that check
    queue[:] = ["2"]
    job_controller.add_batch_process("2", started_uid, worker_name)
    work_dir = runner.get_worker(worker_name).batch.work_dir
    batch_dir = Path(get_job_path(started_uid, None, work_dir))
    batch_dir.mkdir(parents=True)
    dumpfn({"start_time": datetime.now(timezone.utc)}, batch_dir / BATCH_INFO_FILENAME)

    def fail():
        raise OSError("timed out")

    with monkeypatch.context() as m:
        m.setattr(batch_manager, "get_running", fail)
        runner.update_batch_jobs()
    assert get_states() == (BatchState.SUBMITTED, JobState.BATCH_RUNNING)
    started = job_controller.get_batches(batch_uid=started_uid)[0]
    assert started.batch_state == BatchState.RUNNING
    assert len(queue) > 1
    assert job_controller.count_batches() == len(queue) + 1

    runner.update_batch_jobs(submit=False)
    assert get_states() == (BatchState.FINISHED, JobState.REMOTE_ERROR)

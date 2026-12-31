import os


def test_jobs_list(job_controller, two_flows_four_jobs, run_check_cli) -> None:
    from jobflow_remote.jobs.state import JobState

    # split "job id" from "index", because it can be sent to a new line
    columns = ["DB id", "Name", "State", "Job id", "(Index)", "Worker", "Last updated"]
    outputs = columns + [f"add_job{i}" for i in range(1, 5)] + ["READY", "WAITING"]

    run_check_cli(["job", "list"], required_out=outputs)
    run_check_cli(["job", "list", "--count"], required_out="Number of jobs: 4")

    # the output table is squeezed. Hard to check stdout. Just check that runs correctly
    run_check_cli(["job", "list", "-v"])
    run_check_cli(["job", "list", "-vvv"])

    # not checking that the output is actually colored. Just check that runs correctly
    run_check_cli(["job", "list", "--color"], required_out=outputs)

    run_check_cli(
        ["job", "list", "--color"],
        required_out=outputs,
        required_out_colored=[
            "[green]add_job1[/green]",
            "[green]add_job2[/green]",
            "[red]add_job3[/red]",
            "[red]add_job4[/red]",
        ],
    )

    outputs = ["add_job1", "READY"]
    excluded = [f"add_job{i}" for i in range(2, 5)]
    run_check_cli(
        ["job", "list", "-did", "1"], required_out=outputs, excluded_out=excluded
    )
    run_check_cli(
        ["job", "list", "-q", '{"db_id": "1"}'],
        required_out=outputs,
        excluded_out=excluded,
    )
    run_check_cli(
        ["job", "list", "-q", '{"db_id": "1"}', "--count"],
        required_out="Number of jobs: 1",
    )
    run_check_cli(
        ["job", "list", "-q", '{"db_id": {"$in": ["1", "2"]}}', "--count"],
        required_out="Number of jobs: 2",
    )
    run_check_cli(
        ["job", "list", "-q", '{"db_id": {"$in": ["1", "2"]}}', "-did", "1"],
        error=True,
        required_out="Custom_query must not overlap with other query options. Duplicates: {'db_id'}",
    )
    run_check_cli(
        [
            "job",
            "list",
            "-q",
            '{"db_id": {"$in": ["1", "2"]}}',
            "--count",
            "-s",
            "READY",
        ],
        required_out="Number of jobs: 1",
    )
    run_check_cli(
        ["job", "list", "-fid", "1", "--count"], required_out="Number of jobs: 2"
    )
    second_flow_uuid = two_flows_four_jobs[1].uuid
    run_check_cli(
        ["job", "list", "-fid", "1", "-fid", second_flow_uuid, "--count"],
        required_out="Number of jobs: 4",
    )

    # trigger the additional information
    assert job_controller.set_job_state(JobState.REMOTE_ERROR, db_id="1")
    run_check_cli(
        ["job", "list"], required_out=["Get more information about the errors"]
    )

    outputs = ["WAITING", "READY", "State", "DB id", "whatever"]
    excluded = ["add_job1", "add_job2", "Name", "Job id"]
    run_check_cli(
        ["job", "list", "-o", "state,db_id", "-sdk", "whatever"],
        required_out=outputs,
        excluded_out=excluded,
    )

    output = "Header keys not supported: {'not_existing_key'}"
    run_check_cli(
        ["job", "list", "-o", "state,not_existing_key"], required_out=output, error=True
    )

    output = "Options output, verbosity are incompatible"
    run_check_cli(
        ["job", "list", "-o", "state,name", "-vv"], required_out=output, error=True
    )

    # test state filtering
    outputs = ["READY"]
    excluded = ["WAITING", "REMOTE_ERROR"]
    run_check_cli(
        ["job", "list", "-s", "READY"],
        required_out=outputs,
        excluded_out=excluded,
    )
    run_check_cli(
        ["job", "list", "-s", "READY", "--count"], required_out="Number of jobs: 1"
    )

    outputs = ["READY", "REMOTE_ERROR"]
    excluded = ["WAITING"]
    run_check_cli(
        ["job", "list", "-s", "READY", "--error"],
        required_out=outputs,
        excluded_out=excluded,
    )

    outputs = ["REMOTE_ERROR"]
    excluded = ["READY", "WAITING"]
    run_check_cli(
        ["job", "list", "--error"],
        required_out=outputs,
        excluded_out=excluded,
    )

    assert job_controller.set_job_state(JobState.DOWNLOADED, db_id="3")
    outputs = ["REMOTE_ERROR", "DOWNLOADED"]
    excluded = ["READY", "WAITING"]
    run_check_cli(
        ["job", "list", "--error", "--running"],
        required_out=outputs,
        excluded_out=excluded,
    )

    assert job_controller.set_job_state(JobState.DOWNLOADED, db_id="3")
    outputs = ["DOWNLOADED"]
    excluded = ["READY", "WAITING", "REMOTE_ERROR"]
    run_check_cli(
        ["job", "list", "--running"],
        required_out=outputs,
        excluded_out=excluded,
    )
    run_check_cli(
        ["job", "list", "--running", "--count"], required_out="Number of jobs: 1"
    )


def test_jobs_list_latest_flow(
    job_controller, two_flows_four_jobs, run_check_cli
) -> None:
    run_check_cli(
        ["job", "list", "-lf", "1"],
        required_out=["add_job3", "add_job4"],
        excluded_out=["add_job1", "add_job2"],
    )
    run_check_cli(
        ["job", "list", "-lf", "1", "--count"], required_out="Number of jobs: 2"
    )

    run_check_cli(
        ["job", "list", "--latest-flow", "2", "--count"],
        required_out="Number of jobs: 4",
    )

    run_check_cli(
        ["job", "list", "-lf", "5", "--count"], required_out="Number of jobs: 4"
    )

    run_check_cli(
        ["job", "list", "-lf", "1", "-s", "READY"],
        required_out=["add_job3"],
        excluded_out=["add_job1", "add_job2", "add_job4"],
    )
    run_check_cli(
        ["job", "list", "-lf", "1", "--name", "add_job4", "--count"],
        required_out="Number of jobs: 1",
    )

    run_check_cli(
        ["job", "list", "-lf", "1", "-fid", "1"],
        error=True,
        required_out="--latest-flow cannot be combined with --flow-id",
    )
    run_check_cli(
        ["job", "list", "--latest-flow", "0"],
        error=True,
        required_out="--latest-flow must be a positive integer",
    )
    run_check_cli(
        ["job", "list", "--latest-flow=-1"],
        error=True,
        required_out="--latest-flow must be a positive integer",
    )


def test_jobs_list_latest_flow_empty_db(job_controller, run_check_cli) -> None:
    run_check_cli(
        ["job", "list", "-lf", "1", "--count"], required_out="Number of jobs: 0"
    )


def test_jobs_list_settings(
    job_controller, two_flows_four_jobs, monkeypatch, run_check_cli
) -> None:
    from jobflow_remote import SETTINGS

    with monkeypatch.context() as m:
        m.setattr(SETTINGS, "cli_job_list_columns", ["state", "db_id"])

        outputs = ["WAITING", "READY", "State", "DB id"]
        excluded = ["add_job1", "add_job2", "Name", "Job id"]
        run_check_cli(
            ["job", "list"],
            required_out=outputs,
            excluded_out=excluded,
        )

        # using -v will lead to a very large table which isn't fully displayed
        columns = ["DB", "id", "Name", "Sta", "Job", "id", "Wor", "Last", "Loc"]
        outputs = columns + [f"add_job{i}" for i in range(1, 5)] + ["REA", "WAI"]
        run_check_cli(
            ["job", "list", "-v"],
            required_out=outputs,
        )


def test_job_info(job_controller, two_flows_four_jobs, run_check_cli) -> None:
    from jobflow import Flow

    from jobflow_remote import submit_flow
    from jobflow_remote.testing import add

    outputs = ["name = 'add_job1'", "state = 'READY'"]
    excluded_n = ["run_dir = None", "start_time = None"]
    excluded = [*excluded_n, "job = {"]
    run_check_cli(["job", "info", "1"], required_out=outputs, excluded_out=excluded)

    outputs += excluded_n
    run_check_cli(
        ["job", "info", two_flows_four_jobs[0].jobs[0].uuid, "-n"], required_out=outputs
    )

    outputs = ["state = 'READY'", "job = {"]
    run_check_cli(["job", "info", "1", "-vvv"], required_out=outputs)

    run_check_cli(
        ["job", "info", "10"], error=True, required_out="No data matching the request"
    )

    # test job with many parents. The job is wrong, as it does not take a list, but
    # it is not going to be executed.
    parents = [add(1, 5) for _ in range(10)]
    child = add([p.output for p in parents], 2)

    flow = Flow([child, *parents])
    submit_flow(flow, worker="test_local_worker")
    # get the list of parent ids from the DB to be sure to get the correct list ordering
    pids = job_controller.get_job_info(child.uuid).parents
    run_check_cli(
        ["job", "info", child.uuid],
        required_out=[pids[0], pids[-1], "..."],
        excluded_out=[pids[5]],
    )
    run_check_cli(
        ["job", "info", child.uuid, "-vv"],
        required_out=pids,
        excluded_out=["..."],
    )


def test_job_info_by_pid(job_controller, two_flows_four_jobs, run_check_cli):
    # Set a known process ID for one of the jobs
    test_pid = 12345
    job_controller.jobs.update_one(
        {"db_id": "1"}, {"$set": {"remote.process_id": str(test_pid)}}
    )

    # Test successful retrieval of job info by process ID
    outputs = ["name = 'add_job1'", "state = 'READY'", f"'process_id': '{test_pid}'"]
    run_check_cli(["job", "info", "--pid", str(test_pid)], required_out=outputs)

    # Test with invalid process ID
    invalid_pid = 99999
    run_check_cli(
        ["job", "info", "--pid", str(invalid_pid)],
        error=True,
        required_out="No data matching the request",
    )

    # Test that we can't use --pid with other job identification options
    run_check_cli(
        ["job", "info", "1", "--pid", str(test_pid)],
        error=True,
        required_out="Cannot specify both job ID/index and process ID",
    )


def test_set_state(job_controller, two_flows_four_jobs, run_check_cli) -> None:
    from jobflow_remote.jobs.state import JobState

    run_check_cli(
        ["job", "set-state", "UPLOADED", two_flows_four_jobs[0][0].uuid],
        required_out="Operation completed: 1 jobs modified",
    )
    assert (
        job_controller.get_job_info(job_id=two_flows_four_jobs[0][0].uuid).state
        == JobState.UPLOADED
    )
    assert (
        job_controller.get_job_info(job_id=two_flows_four_jobs[0][1].uuid).state
        == JobState.WAITING
    )
    assert (
        job_controller.get_job_info(job_id=two_flows_four_jobs[1][0].uuid).state
        == JobState.READY
    )
    assert (
        job_controller.get_job_info(job_id=two_flows_four_jobs[1][1].uuid).state
        == JobState.WAITING
    )
    run_check_cli(
        ["job", "set-state", "UPLOADED", "10"],
        required_out="No Job matching criteria",
        error=True,
    )

    run_check_cli(
        ["job", "set-state", "COMPLETED", "--state", "WAITING"],
        required_out="Operation completed: 2 jobs modified",
    )

    assert (
        job_controller.get_job_info(job_id=two_flows_four_jobs[0][0].uuid).state
        == JobState.UPLOADED
    )
    assert (
        job_controller.get_job_info(job_id=two_flows_four_jobs[0][1].uuid).state
        == JobState.COMPLETED
    )
    assert (
        job_controller.get_job_info(job_id=two_flows_four_jobs[1][0].uuid).state
        == JobState.READY
    )
    assert (
        job_controller.get_job_info(job_id=two_flows_four_jobs[1][1].uuid).state
        == JobState.COMPLETED
    )


def test_rerun(job_controller, two_flows_four_jobs, run_check_cli) -> None:
    from jobflow_remote.jobs.runner import Runner
    from jobflow_remote.jobs.state import JobState

    runner = Runner()
    runner.run_one_job(db_id="1")

    job_info = job_controller.get_job_info(db_id="1")
    assert job_info.state == JobState.COMPLETED
    assert len(os.listdir(job_info.run_dir)) > 0

    # rerun without deleting files
    run_check_cli(
        ["job", "rerun", "-did", "1", "-f", "-nd"],
        required_out="Operation completed: 2 jobs modified",
    )

    assert len(os.listdir(job_info.run_dir)) > 0
    assert job_controller.get_job_info(db_id="1").state == JobState.READY

    # fails because already READY
    run_check_cli(["job", "rerun", "-did", "1"], required_out="Error while rerunning")

    # set the job back to completed to try deleting the files as well
    assert job_controller.set_job_state(JobState.COMPLETED, db_id="1")

    # note: here only 1 job is modified, since the child was not set to READY
    run_check_cli(
        ["job", "rerun", "-did", "1", "-f"],
        required_out="Operation completed: 1 jobs modified",
    )

    assert os.path.isdir(job_info.run_dir)
    ji = job_controller.get_job_info(db_id="1")
    assert ji.state == JobState.READY
    assert ji.remote.prerun_cleanup

    # set the job back to completed and set remote.cleanup=False. rerun with --no-delete
    assert job_controller.set_job_state(JobState.COMPLETED, db_id="1")
    assert job_controller.set_job_doc_properties(
        {"remote.prerun_cleanup": False}, db_id="1"
    )
    run_check_cli(
        ["job", "rerun", "-did", "1", "-f", "-nd"],
    )

    ji = job_controller.get_job_info(db_id="1")
    assert ji.state == JobState.READY
    assert not ji.remote.prerun_cleanup


def test_retry(job_controller, two_flows_four_jobs, run_check_cli) -> None:
    from jobflow_remote.jobs.state import JobState

    assert job_controller.set_job_state(JobState.UPLOADED, db_id="1")
    assert job_controller.get_job_info(db_id="1").state == JobState.UPLOADED

    run_check_cli(
        ["job", "retry", "-did", "1", "-bl"],
        required_out="Operation completed: 1 jobs modified",
    )
    assert job_controller.get_job_info(db_id="1").state == JobState.UPLOADED
    run_check_cli(["job", "retry", "-did", "2"], required_out="Error while retrying")


def test_pause_resume(job_controller, two_flows_four_jobs, run_check_cli) -> None:
    from jobflow_remote.jobs.state import JobState

    run_check_cli(
        ["job", "pause", "-did", "1"],
        required_out="Operation completed: 1 jobs modified",
    )
    run_check_cli(["job", "pause", "-did", "1"], required_out="Error while pausing")
    assert job_controller.get_job_info(db_id="1").state == JobState.PAUSED

    run_check_cli(
        ["job", "resume", "-did", "1"],
        required_out="Operation completed: 1 jobs modified",
    )
    assert job_controller.get_job_info(db_id="1").state == JobState.READY
    run_check_cli(["job", "resume", "-did", "1"], required_out="Error while resuming")

    # test the deprecated version. Remove when job play is removed.
    run_check_cli(
        ["job", "play", "-did", "1"],
        required_out=["Error while resuming", "deprecated"],
    )


def test_stop_resume(job_controller, two_flows_four_jobs, run_check_cli) -> None:
    from jobflow_remote.jobs.state import JobState

    run_check_cli(
        ["job", "stop", "-did", "1", "-bl"],
        required_out="Operation completed: 1 jobs modified",
    )
    run_check_cli(["job", "stop", "-did", "1"], required_out="Error while stopping")
    assert job_controller.get_job_info(db_id="1").state == JobState.USER_STOPPED

    run_check_cli(
        ["job", "resume", "-did", "1"],
        required_out="Operation completed: 1 jobs modified",
    )
    assert job_controller.get_job_info(db_id="1").state == JobState.READY


def test_queue_out(job_controller, one_job, run_check_cli) -> None:
    from jobflow_remote.jobs.runner import Runner

    run_check_cli(
        ["job", "queue-out", "1"],
        required_out=["The remote folder has not been created yet"],
    )

    runner = Runner()
    runner.run_one_job(db_id="1")

    run_check_cli(
        ["job", "queue-out", "1"], required_out=["Queue output from", "add_job"]
    )

    run_check_cli(
        ["job", "queue-out", "10"],
        required_out="No data matching the request",
        error=True,
    )


def test_set_worker(job_controller, one_job, run_check_cli) -> None:
    run_check_cli(
        ["job", "set", "worker", "-did", "1", "test_local_worker_2"],
        required_out="Operation completed: 1 jobs modified",
    )

    assert job_controller.get_job_info(db_id="1").worker == "test_local_worker_2"


def test_set_exec_config(job_controller, one_job, run_check_cli) -> None:
    run_check_cli(
        ["job", "set", "exec-config", "-did", "1", "test"],
        required_out="Operation completed: 1 jobs modified",
    )

    assert job_controller.get_job_doc(db_id="1").exec_config == "test"


def test_set_resources(job_controller, one_job, run_check_cli) -> None:
    run_check_cli(
        ["job", "set", "resources", "-did", "1", '{"ntasks": 1}'],
        required_out="Operation completed: 1 jobs modified",
    )

    assert job_controller.get_job_doc(db_id="1").resources == {"ntasks": 1}


def test_set_priority(job_controller, one_job, run_check_cli) -> None:
    assert job_controller.get_job_doc(db_id="1").priority == 0
    run_check_cli(
        ["job", "set", "priority", "-did", "1", "10"],
        required_out="Operation completed: 1 jobs modified",
    )

    assert job_controller.get_job_doc(db_id="1").priority == 10


def test_job_dump(job_controller, one_job, tmp_dir, run_check_cli) -> None:
    import os

    run_check_cli(["job", "dump", "-did", "1"])
    assert os.path.isfile("jobs_dump.json")


def test_output(job_controller, one_job, run_check_cli) -> None:
    from jobflow_remote.jobs.runner import Runner

    run_check_cli(["job", "output", "1"], required_out="has no output", error=True)

    runner = Runner()
    runner.run_one_job(db_id="1")

    run_check_cli(["job", "output", "1"], required_out="6")


def test_files_list(job_controller, one_job, run_check_cli) -> None:
    from jobflow_remote.jobs.runner import Runner

    run_check_cli(
        ["job", "files", "ls", "1"],
        required_out="The remote folder has not been created yet",
    )

    runner = Runner()
    runner.run_one_job(db_id="1")

    run_check_cli(["job", "files", "ls", "1"], required_out=["queue.out", "queue.err"])

    run_check_cli(
        ["job", "files", "ls", "10"],
        error=True,
        required_out="No data matching the request",
    )


def test_files_get(job_controller, one_job, tmp_dir, run_check_cli) -> None:
    import os

    from jobflow_remote.jobs.runner import Runner

    run_check_cli(
        ["job", "files", "get", "1", "queue.err"],
        required_out="The remote folder has not been created yet",
    )

    runner = Runner()
    runner.run_one_job(db_id="1")

    run_check_cli(["job", "files", "get", "1", "queue.out"])
    assert os.path.isfile("queue.out")

    run_check_cli(
        ["job", "files", "get", "10", "queue.out"],
        error=True,
        required_out="No data matching the request",
    )


def test_files_delete(
    job_controller,
    two_flows_four_jobs,
    run_check_cli,
    daemon_manager,
    wait_daemon_started,
    wait_daemon_shutdown,
) -> None:
    import os

    from jobflow_remote.jobs.runner import Runner
    from jobflow_remote.jobs.state import JobState

    run_check_cli(
        ["job", "files", "get", "1", "queue.err"],
        required_out="The remote folder has not been created yet",
    )

    runner = Runner()
    runner.run_one_job(db_id="1")
    runner.run_one_job(db_id="2")

    run_check_cli(
        ["job", "files", "delete", "10"],
        required_out="No data matching the request",
        error=True,
    )

    job_info1 = job_controller.get_job_info(db_id="1")
    assert os.path.exists(job_info1.run_dir)
    run_check_cli(["job", "files", "delete", "1"], required_out="Folder deleted")
    assert not os.path.exists(job_info1.run_dir)

    job_info2 = job_controller.get_job_info(db_id="2")
    assert os.path.exists(job_info2.run_dir)
    os.unlink(os.path.join(job_info2.run_dir, "jfremote_in.json"))
    run_check_cli(
        ["job", "files", "delete", "2"],
        required_out=["The files were not deleted in folder"],
        error=True,
    )
    assert os.path.exists(job_info2.run_dir)

    run_check_cli(
        ["job", "files", "delete", "3"],
        required_out=["The remote folder has not been created yet"],
    )

    runner.run_one_job(db_id="3", target_state=JobState.RUNNING)
    run_check_cli(
        ["job", "files", "delete", "3"],
        required_out=["run the command with the --all-states option"],
        error=True,
    )
    job_info3 = job_controller.get_job_info(db_id="3")
    assert os.path.exists(job_info3.run_dir)

    daemon_manager.start()
    wait_daemon_started(daemon_manager)
    run_check_cli(
        ["job", "files", "delete", "3", "--all-states"],
        excluded_out="Folder deleted",
        required_out="The daemon should not be running while performing this operation",
        error=True,
    )

    run_check_cli(
        ["job", "files", "delete", "3", "--all-states", "--force"],
        excluded_out=["run the command with the --all-states option"],
        required_out="Folder deleted",
    )
    assert not os.path.exists(job_info3.run_dir)

    daemon_manager.shut_down()
    wait_daemon_shutdown(daemon_manager)


def test_delete(job_controller, two_flows_four_jobs, run_check_cli) -> None:
    run_check_cli(
        ["job", "delete", "-did", "2", "--output"],
        required_out="Operation completed: 1 jobs modified",
    )
    flow_doc = job_controller.get_flow_info_by_job_uuid(two_flows_four_jobs[0][0].uuid)

    assert len(flow_doc["jobs"]) == 1
    assert len(flow_doc["ids"]) == 1
    assert len(flow_doc["parents"]) == 1
    assert len(flow_doc["parents"][two_flows_four_jobs[0][0].uuid]["1"]) == 0


def test_queries(job_controller, two_flows_four_jobs, run_check_cli) -> None:
    import datetime

    # test different query methods

    run_check_cli(
        ["job", "pause", "-meta", '{"test_meta": 1}'],
        required_out="Operation completed: 1 jobs modified",
    )

    req_output_all = [
        "Operation completed: 1 jobs modified",
        "No filter has been set. This will apply the change to all the jobs in the DB.",
    ]
    run_check_cli(
        ["job", "resume"],
        cli_input="y",
        required_out=req_output_all,
    )

    run_check_cli(
        ["job", "pause", "--query", "db_id=1"],
        required_out="Operation completed: 1 jobs modified",
    )

    req_output_partial = [
        "Operation completed: 1 jobs modified",
        "Error while resuming for job 2 ValueError: Job in state WAITING. The action cannot be performed",
    ]
    run_check_cli(
        ["job", "resume", "--worker", "test_local_worker"],
        cli_input="y",
        required_out=req_output_partial,
    )

    now = datetime.datetime.now()
    yesterday = (now - datetime.timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%S")
    tomorrow = (now + datetime.timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%S")
    run_check_cli(
        ["job", "pause", "--start-date", tomorrow],
        required_out="Operation completed: 0 jobs modified",
    )
    run_check_cli(
        ["job", "pause", "--start-date", yesterday],
        required_out="Operation completed: 4 jobs modified",
    )

    run_check_cli(
        ["job", "resume", "--end-date", yesterday],
        required_out="Operation completed: 0 jobs modified",
    )
    run_check_cli(
        ["job", "resume", "--end-date", tomorrow],
        required_out="Operation completed: 4 jobs modified",
    )

    run_check_cli(
        ["job", "pause", "--days", "1"],
        required_out="Operation completed: 4 jobs modified",
    )

    run_check_cli(
        ["job", "resume", "--hours", "1"],
        required_out="Operation completed: 4 jobs modified",
    )

    run_check_cli(
        ["job", "pause", "--start-date", yesterday, "--days", "1"],
        required_out="Options start_date, days are incompatible",
        error=True,
    )

    run_check_cli(
        ["job", "pause", "--name", "addxxx"],
        required_out="Operation completed: 0 jobs modified",
    )
    run_check_cli(
        ["job", "pause", "--name", "add_job1"],
        required_out="Operation completed: 1 jobs modified",
    )
    run_check_cli(
        ["job", "resume", "--name", "add_job*"],
        required_out="Operation completed: 1 jobs modified",
    )


def test_report(job_controller, run_check_cli) -> None:
    from datetime import datetime

    from jobflow import Flow

    from jobflow_remote import submit_flow
    from jobflow_remote.jobs.runner import Runner
    from jobflow_remote.testing import add_sleep

    now = datetime.now()
    output = [
        "Job Summary",
        "Job State Distribution",
        "Job Trends",
        now.strftime("%Y-%m-%d"),
    ]
    excluded = ["Longest running jobs"]

    # run first with an empty db to check that everything works fine
    run_check_cli(
        ["job", "report", "days", "2"],
        required_out=[*output, "Running Jobs │   0"],
        excluded_out=excluded,
    )

    # a long sleeping job. Will not finish.
    j = add_sleep(1, 10)
    flow = Flow([j])
    submit_flow(flow, worker="test_local_worker")

    output.append("Worker Jobs Distribution")

    run_check_cli(
        ["job", "report", "days", "2"],
        required_out=[*output, "Running Jobs │   0"],
        excluded_out=excluded,
    )

    runner = Runner()
    runner.run(ticks=2)

    run_check_cli(
        ["job", "report", "days", "2"],
        required_out=output + excluded + ["Running Jobs │   1"],
    )


def test_todir(job_controller, one_job, run_check_cli):
    from jobflow_remote.jobs.runner import Runner

    run_check_cli(
        ["job", "todir", "1"],
        required_out="The selected Job does not have a run_dir defined yet",
        error=True,
    )

    runner = Runner()
    runner.run_one_job()

    # outputs from the connected shell are either not executed properly
    # or not captured from run_check_cli.
    # Matching the run_dir seems to have problems due to the newlines present in the
    # captured output that can split the path over multiple lines
    run_check_cli(
        ["job", "todir", "1"],
        cli_input="exit",
        required_out=["Connecting to worker test_local_worker"],
    )


def test_cloud_worker(cloud_worker, job_controller, runner, tmp_dir, run_check_cli):
    from qtoolkit.core.data_objects import QCloudResources

    from jobflow_remote import submit_flow
    from jobflow_remote.testing import add, write_file

    submit_flow(write_file(42), worker="test_cloud_worker")
    runner.run_one_job(db_id="1")

    run_check_cli(["job", "files", "ls", "1"], required_out="results.txt")
    run_check_cli(["job", "files", "get", "1", "results.txt"])
    with open("results.txt") as f:
        assert f.read() == "42"

    # no queue files and no shell on a cloud worker
    run_check_cli(["job", "queue-out", "1"], required_out="cloud logs", error=True)
    run_check_cli(["job", "todir", "1"], required_out="interactive shell", error=True)

    run_check_cli(
        ["project", "check", "-w", "test_cloud_worker"],
        required_out="✓ Worker test_cloud_worker",
    )

    submit_flow(add(1, 2), worker="test_cloud_worker")
    set_resources = ["job", "set", "resources", "-did", "2", '{"vcpus": 2}']
    run_check_cli([*set_resources, "-qcr"], required_out="1 jobs modified")
    assert job_controller.get_job_doc(db_id="2").resources == QCloudResources(vcpus=2)
    # the values are strings and are converted
    set_resources[-1] = "vcpus=0.5,memory=4096,queue_name=1"
    run_check_cli([*set_resources, "-qcr", "-r"], required_out="1 jobs modified")
    assert job_controller.get_job_doc(db_id="2").resources == QCloudResources(
        vcpus=0.5, memory=4096, queue_name="1"
    )
    run_check_cli([*set_resources, "-qcr", "-qr"], error=True)

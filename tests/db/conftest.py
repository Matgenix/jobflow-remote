import os
import random
import warnings

import pytest


def _get_random_name(length=6):
    return "".join(random.choice("abcdef") for _ in range(length))


@pytest.fixture(scope="session")
def store_database_name() -> str:
    return "jfremote_db_tests__"


@pytest.fixture(scope="session")
def mongoclient():
    """
    Generate a MongoClient for a local database.
    If a local DB is already available is that one (should be the one used in
    the CI or by developers with an accessible local DB). Otherwise, generate
    one with pymongo_inmemory, that should be installed.
    """
    import pymongo

    mc = pymongo.MongoClient(host="localhost", port=27017)
    # try connecting to the DB with a short delay, since the DB is local it
    # should not take long to reply
    try:
        with pymongo.timeout(1):
            mc.server_info()
        yield mc
    except Exception as e:
        warnings.warn(
            f"Could not connect to a local DB {getattr(e, 'message', str(e))}. Trying "
            "with pymongo_inmemory",
            stacklevel=2,
        )

        try:
            import pymongo_inmemory
        except ImportError as exc:
            raise pytest.skip(
                "No local DB and pymongo_inmemory. Either start a local mongodb or "
                "install pymongo_inmemory"
            ) from exc

        mc = pymongo_inmemory.MongoClient()
        assert mc.server_info()

        yield mc
        # stop the db started by pymongo_inmemory
        mc.close()


@pytest.fixture(scope="session")
def mongo_jobstore(store_database_name):
    from jobflow import JobStore
    from maggma.stores import MongoStore

    store = JobStore(MongoStore(store_database_name, "outputs"))
    store.connect()
    return store


@pytest.fixture(scope="session", autouse=True)
def write_tmp_settings(
    random_project_name,
    store_database_name,
    mongoclient,
    tmp_proj_work_dirs,
):
    """Collects the various sub-configs and writes them to a temporary file in a
    temporary directory."""
    tmp_proj_dir, workdir = tmp_proj_work_dirs

    os.environ["JFREMOTE_PROJECT"] = random_project_name
    # Set config file to a random path so that we don't accidentally load the default
    os.environ["JFREMOTE_CONFIG_FILE"] = _get_random_name(length=10) + ".json"
    # This import must come after setting the env vars as jobflow loads the default
    # config on import
    write_project_conf(
        mongoclient, random_project_name, store_database_name, tmp_proj_dir, workdir
    )

    # In some cases it seems that the SETTINGS have already been imported
    # and thus not taking the new configurations into account.
    # Regenerate the JobflowRemoteSettings after setting paths and project
    import jobflow_remote
    from jobflow_remote.config.settings import JobflowRemoteSettings

    jobflow_remote.SETTINGS = JobflowRemoteSettings()


def write_project_conf(mongoclient, project_name, database_name, tmp_proj_dir, workdir):
    from jobflow_remote.config import Project

    project = Project(
        name=project_name,
        jobstore={
            "docs_store": {
                "type": "MongoStore",
                "database": database_name,
                "host": mongoclient.HOST,
                "port": mongoclient.PORT,
                "collection_name": "docs",
            },
            "additional_stores": {
                "big_data": {
                    "type": "GridFSStore",
                    "database": database_name,
                    "host": mongoclient.HOST,
                    "port": mongoclient.PORT,
                    "collection_name": "data",
                },
            },
        },
        queue={
            "store": {
                "type": "MongoStore",
                "database": database_name,
                "host": mongoclient.HOST,
                "port": mongoclient.PORT,
                "collection_name": "jobs",
            },
        },
        log_level="debug",
        workers={
            "test_local_worker": dict(
                type="local",
                scheduler_type="shell",
                work_dir=str(workdir),
                resources={},
            ),
            "test_local_worker_2": dict(
                type="local",
                scheduler_type="shell",
                work_dir=str(workdir),
                resources={},
            ),
            "test_local_batch_worker": dict(
                type="local",
                scheduler_type="shell",
                work_dir=str(workdir),
                batch={
                    "jobs_handle_dir": str(workdir / "batch_handle"),
                    "work_dir": str(workdir / "batch_work"),
                    "max_wait": 3,
                    "sleep_time": 0.5,
                },
                max_jobs=4,
            ),
        },
        exec_config={"test": {"export": {"TESTING_ENV_VAR": project_name}}},
        runner=dict(
            delay_checkout=1,
            delay_check_run_status=1,
            delay_advance_status=1,
            max_step_attempts=3,
            delta_retry=(1, 1, 1),
        ),
        optional_jobstores={
            "other_jobstore": {
                "docs_store": {
                    "type": "MongoStore",
                    "database": database_name,
                    "host": mongoclient.HOST,
                    "port": mongoclient.PORT,
                    "collection_name": "other_docs",
                },
                "additional_stores": {
                    "big_data": {
                        "type": "GridFSStore",
                        "database": database_name,
                        "host": mongoclient.HOST,
                        "port": mongoclient.PORT,
                        "collection_name": "other_data",
                    },
                },
            },
        },
    )
    project_json = project.model_dump_json(indent=2)
    with open(tmp_proj_dir / f"{project_name}.json", "w") as f:
        f.write(project_json)


@pytest.fixture()
def cloud_worker(request, patch_project, monkeypatch):
    """
    Add a CloudWorker named test_cloud_worker to the project.

    The configuration is cloud_worker_dict or the fixture given as parameter. The
    mock services do not run the jobs, so the command of the container is
    executed when the job is submitted. Use it before the fixtures that load the
    project (e.g. job_controller).
    """
    # This skips the test if qtoolkit has no API schedulers.
    cloud_worker_dict = request.getfixturevalue(
        getattr(request, "param", "cloud_worker_dict")
    )
    import shlex

    from qtoolkit.api.base import BaseAPISchedulerIO
    from qtoolkit.core.data_objects import QCloudResources

    from jobflow_remote import SETTINGS
    from jobflow_remote.testing.cli import run_check_cli

    submit = BaseAPISchedulerIO.submit

    def submit_and_run(self, commands, options=None):
        result = submit(self, commands=commands, options=options)
        executable, *args = shlex.split("\n".join(commands))
        assert executable == "jf"
        run_check_cli(args)
        return result

    monkeypatch.setattr(BaseAPISchedulerIO, "submit", submit_and_run)
    # the -fe option in the command of the container changes this setting
    monkeypatch.setattr(SETTINGS, "cli_full_exc", True)

    resources = QCloudResources(time_limit=600).as_dict()
    worker_dict = {**cloud_worker_dict, "resources": resources}
    patch_project({"_set": {"workers->test_cloud_worker": worker_dict}})


@pytest.fixture()
def create_tmp_project(
    random_project_name,
    store_database_name,
    mongoclient,
    tmp_proj_work_dirs,
    wait_daemon_shutdown,
):
    from jobflow_remote import JobController
    from jobflow_remote.jobs.daemon import DaemonManager

    project_names = []
    database_names = []
    tmp_proj_dir, workdir = tmp_proj_work_dirs

    def create_with_suffix(suffix):
        project_name = random_project_name + suffix
        database_name = store_database_name + suffix
        project_names.append(project_name)
        database_names.append(database_name)
        write_project_conf(
            mongoclient=mongoclient,
            project_name=project_name,
            database_name=database_name,
            tmp_proj_dir=tmp_proj_dir,
            workdir=workdir,
        )
        jc = JobController.from_project_name(project_name)
        jc.reset()
        return jc, project_name

    try:
        yield create_with_suffix
    finally:
        for pn in project_names:
            try:
                dm = DaemonManager.from_project_name(pn)
                dm.shut_down()
                wait_daemon_shutdown(dm)
            except Exception:
                pass
            try:
                (tmp_proj_dir / f"{pn}.json").unlink(missing_ok=True)
            except Exception:
                pass
        for dn in database_names:
            try:
                mongoclient.drop_database(dn)
            except Exception:
                pass


@pytest.fixture()
def one_job(random_project_name):
    """Add one flow with one job to the DB."""
    from jobflow import Flow

    from jobflow_remote import submit_flow
    from jobflow_remote.testing import add

    j = add(1, 5)
    j.name = "add_job"
    flow = Flow([j])
    submit_flow(flow, worker="test_local_worker")

    return flow


@pytest.fixture()
def two_flows_four_jobs(random_project_name):
    """Add two flows with two jobs each to the DB"""
    from jobflow import Flow

    from jobflow_remote import submit_flow
    from jobflow_remote.testing import add

    add_first = add(1, 5)
    add_first.name = "add_job1"
    add_second = add(add_first.output, 5)
    add_second.name = "add_job2"

    add_first.update_metadata({"test_meta": 1})

    flow = Flow([add_first, add_second])
    flow.name = "flow_1"
    flow.metadata["f1_metadata"] = "some_info"
    submit_flow(flow, worker="test_local_worker")

    add_third = add(1, 5)
    add_third.name = "add_job3"
    add_fourth = add(add_third.output, 5)
    add_fourth.name = "add_job4"

    flow2 = Flow([add_third, add_fourth])
    flow2.name = "flow_2"
    submit_flow(flow2, worker="test_local_worker")

    return [flow, flow2]

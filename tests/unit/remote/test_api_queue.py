import pytest


def test_api_queue_manager(cloud_worker_dict):
    import boto3
    from qtoolkit.core.data_objects import (
        CancelStatus,
        QCloudResources,
        SubmissionStatus,
    )

    from jobflow_remote.config.base import CloudWorker
    from jobflow_remote.remote import build_queue_manager
    from jobflow_remote.remote.api_queue import APIQueueManager

    scheduler_io = CloudWorker(**cloud_worker_dict).get_scheduler_io()
    queue_manager = build_queue_manager(scheduler_io, host=None)
    assert isinstance(queue_manager, APIQueueManager)

    result = queue_manager.submit(
        commands="run_job",
        options=QCloudResources(job_name="test", vcpus=2, memory=4096),
        pre_run=["echo pre1", "echo pre2"],
        post_run="echo post",
        export={"OMP_NUM_THREADS": "2"},
        modules=["python/3.12"],
    )
    assert result.status == SubmissionStatus.SUCCESSFUL

    batch = boto3.client("batch", region_name="us-east-1")
    batch_job = batch.describe_jobs(jobs=[result.job_id])["jobs"][0]
    assert batch_job["jobName"].startswith("test")
    script = batch_job["container"]["command"][-1]
    for line in ("echo pre2", "export OMP_NUM_THREADS=2", "module load python/3.12"):
        assert line in script
    # the exit code is that of the job
    assert script.endswith("run_job\n_jf_rc=$?\necho post\nexit $_jf_rc")

    jobs = queue_manager.get_jobs_list(jobs=[result.job_id])
    assert [j.job_id for j in jobs] == [result.job_id]
    with pytest.raises(NotImplementedError):
        queue_manager.get_jobs_list(user="user")
    assert queue_manager.cancel(result.job_id).status == CancelStatus.SUCCESSFUL


def test_api_queue_manager_set_job_options():
    pytest.importorskip("qtoolkit.api")
    from qtoolkit.api import AWSBatchIO
    from qtoolkit.core.data_objects import QCloudResources, QResources
    from qtoolkit.core.exceptions import UnsupportedResourcesError

    from jobflow_remote.remote.api_queue import APIQueueManager

    queue_manager = APIQueueManager(AWSBatchIO(job_queue="q", job_definition="jd"))

    def set_options(resources):
        return queue_manager.set_job_options(
            resources, "name", "queue.out", "queue.err"
        )

    tags = {"tags": {"project": "test"}}
    assert set_options({}) == QCloudResources(job_name="name", scheduler_kwargs={})
    assert set_options(tags) == QCloudResources(job_name="name", scheduler_kwargs=tags)
    assert set_options(QCloudResources(vcpus=2)) == QCloudResources(
        job_name="name", vcpus=2
    )
    assert set_options(QCloudResources(job_name="other")).job_name == "other"
    for resources in (QResources(), QResources(processes=4)):
        with pytest.raises(UnsupportedResourcesError, match="not support QResources"):
            set_options(resources)

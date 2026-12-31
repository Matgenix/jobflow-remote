import pytest


def test_queue_manager_set_job_options():
    pytest.importorskip("qtoolkit.api")
    from qtoolkit.core.data_objects import QCloudResources, QResources
    from qtoolkit.core.exceptions import UnsupportedResourcesError
    from qtoolkit.io.slurm import SlurmIO

    from jobflow_remote.remote.api_queue import build_queue_manager
    from jobflow_remote.remote.queue import QueueManager

    queue_manager = build_queue_manager(SlurmIO(), host=None)
    assert isinstance(queue_manager, QueueManager)

    args = ("name", "queue.out", "queue.err")
    resources = queue_manager.set_job_options({"ntasks": 2}, *args)
    assert resources == {
        "ntasks": 2,
        "job_name": "name",
        "qout_path": "queue.out",
        "qerr_path": "queue.err",
    }
    resources = queue_manager.set_job_options(QResources(processes=2), *args)
    assert (resources.job_name, resources.output_filepath) == ("name", "queue.out")
    with pytest.raises(UnsupportedResourcesError, match="not support QCloudResources"):
        queue_manager.set_job_options(QCloudResources(vcpus=2), *args)

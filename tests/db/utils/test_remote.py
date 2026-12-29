import pytest


def test_share_hosts(mocker):
    import jobflow_remote
    from jobflow_remote.config.base import Project
    from jobflow_remote.utils.remote import SharedHosts

    mocker.patch("jobflow_remote.remote.host.local.LocalHost.close")

    with SharedHosts() as shared_hosts1:
        host1 = shared_hosts1.get_host("test_local_worker")
        assert len(shared_hosts1._hosts) == 1
        with SharedHosts() as shared_hosts2:
            assert len(shared_hosts2._hosts) == 1
            host2 = shared_hosts2.get_host("test_local_worker")
            # hosts should be the same instance
            assert shared_hosts1 is shared_hosts2
            assert host1 is host2

        # after leaving the first context manager the close should not be called
        jobflow_remote.remote.host.local.LocalHost.close.assert_not_called()

    # close() called only once after leaving the outermost context manager
    jobflow_remote.remote.host.local.LocalHost.close.assert_called_once()

    # validate incompatibility with multiple projects
    fake_project = Project(name="fake", queue={})
    with (
        SharedHosts() as shared_hosts1,
        pytest.raises(ValueError, match="SharedHosts is already active for project"),
        SharedHosts(project=fake_project),
    ):
        pass


def test_cloud_worker(cloud_worker, s3_storage):
    from jobflow_remote.utils.remote import SharedHosts

    with SharedHosts() as shared_hosts:
        assert shared_hosts.get_transfer_backend("test_cloud_worker") == s3_storage
        with pytest.raises(TypeError, match="does not have a host"):
            shared_hosts.get_host("test_cloud_worker")

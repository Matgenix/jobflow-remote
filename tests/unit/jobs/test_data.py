import pytest


def _get_job_doc_dict(resources) -> dict:
    """Generate the dict of a JobDoc, as inserted in the DB, with the given resources."""
    from jobflow_remote.jobs.data import get_initial_job_doc_dict
    from jobflow_remote.testing import add

    # returns JobDoc.as_db_dict(): validating it back with JobDoc is the DB round trip
    return get_initial_job_doc_dict(
        add(1, 2),
        parents=None,
        db_id="1",
        worker="test_worker",
        exec_config=None,
        resources=resources,
        priority=0,
    )


@pytest.mark.parametrize(
    "resources",
    [
        None,
        {},
        {"processes": 4},
        {"nodes": 2, "processes_per_node": 4},
        {"ntasks": 4, "time": "01:00:00"},
        # a serialized object that is not a resources object
        {"@module": "qtoolkit.core.data_objects", "@class": "QJobInfo", "nodes": 1},
        # a serialized object whose module cannot be imported
        {"@module": "not_installed_module", "@class": "QResources", "processes": 4},
    ],
)
def test_job_doc_resources_dict(resources) -> None:
    # dictionaries are never converted to QResources, even if they are valid
    # arguments for QResources, unless they are serialized resources objects.
    from copy import deepcopy

    from jobflow_remote.jobs.data import JobDoc

    # Make a copy to avoid in place modification
    db_dict = _get_job_doc_dict(deepcopy(resources))
    assert db_dict["resources"] == resources

    job_doc = JobDoc.model_validate(db_dict)
    assert type(job_doc.resources) is type(resources)
    assert job_doc.resources == resources
    assert job_doc.as_db_dict()["resources"] == resources


def test_job_doc_resources_qresources() -> None:
    from qtoolkit.core.data_objects import ProcessPlacement, QResources

    from jobflow_remote.jobs.data import JobDoc

    qr = QResources(
        queue_name="test",
        process_placement=ProcessPlacement.NO_CONSTRAINTS,
        scheduler_kwargs={"a": 1},
    )

    db_dict = _get_job_doc_dict(qr)
    assert db_dict["resources"] == qr.as_dict()

    # deserialized from the stored dict
    job_doc = JobDoc.model_validate(db_dict)
    assert isinstance(job_doc.resources, QResources)
    assert job_doc.resources == qr
    assert job_doc.as_db_dict()["resources"] == db_dict["resources"]

    # an instance is kept as it is
    job_doc = JobDoc.model_validate({**db_dict, "resources": qr})
    assert job_doc.resources is qr
    assert job_doc.as_db_dict()["resources"] == qr.as_dict()


def test_job_doc_resources_subclass(monkeypatch) -> None:
    # subclasses of QResources defined in other packages are deserialized
    import sys
    import types
    from dataclasses import dataclass

    from qtoolkit.core.data_objects import QResources

    from jobflow_remote.jobs.data import JobDoc

    module_name = "jfremote_test_ext_resources"

    @dataclass
    class ExtResources(QResources):
        extra: int | None = None

    # make the subclass importable from its "@module", as for an external package
    ExtResources.__module__ = module_name
    module = types.ModuleType(module_name)
    module.ExtResources = ExtResources
    monkeypatch.setitem(sys.modules, module_name, module)

    ext_res = ExtResources(processes=4, extra=3)
    db_dict = _get_job_doc_dict(ext_res)
    assert db_dict["resources"]["@class"] == "ExtResources"

    job_doc = JobDoc.model_validate(db_dict)
    assert isinstance(job_doc.resources, ExtResources)
    assert job_doc.resources == ext_res
    assert job_doc.as_db_dict()["resources"] == db_dict["resources"]


def test_job_doc_resources_invalid_serialized() -> None:
    from pydantic import ValidationError
    from qtoolkit.core.data_objects import QResources

    from jobflow_remote.jobs.data import JobDoc

    db_dict = _get_job_doc_dict(None)
    db_dict["resources"] = {**QResources().as_dict(), "ntasks": 4}

    with pytest.raises(
        ValidationError, match="Error while deserializing the resources as QResources"
    ):
        JobDoc.model_validate(db_dict)


def test_job_doc_resources_qcloudresources() -> None:
    pytest.importorskip("qtoolkit.api")
    from qtoolkit.core.data_objects import QCloudResources

    from jobflow_remote.jobs.data import JobDoc

    resources = QCloudResources(vcpus=4, memory=8192, time_limit=600)
    db_dict = _get_job_doc_dict(resources)
    assert db_dict["resources"] == resources.as_dict()

    job_doc = JobDoc.model_validate(db_dict)
    assert job_doc.resources == resources
    assert job_doc.as_db_dict()["resources"] == db_dict["resources"]

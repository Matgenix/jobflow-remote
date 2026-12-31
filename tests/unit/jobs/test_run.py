import io

import pytest

RUN_DIR = "/jf_work/job"


def _upload_job(storage, job, run_dir=RUN_DIR, prerun_cleanup=False):
    """Upload the input file of a Job, as done by the Runner."""
    from jobflow import JobStore
    from maggma.stores import MemoryStore

    from jobflow_remote.jobs.data import get_initial_job_doc_dict
    from jobflow_remote.remote.data import get_remote_in_file, get_remote_store

    doc = get_initial_job_doc_dict(
        job,
        parents=None,
        db_id="1",
        worker="test_worker",
        exec_config=None,
        resources=None,
        priority=0,
    )
    doc["remote"]["prerun_cleanup"] = prerun_cleanup
    store = get_remote_store(JobStore(MemoryStore()), work_dir=".", config_dict=None)
    in_file = get_remote_in_file(doc["job"], store, doc)
    storage.remove(f"{run_dir}/jfremote_out.json")
    storage.put(in_file, f"{run_dir}/jfremote_in.json")


def _get_json(storage, name, tmp_path, run_dir=RUN_DIR):
    from monty.serialization import loadfn

    storage.get(f"{run_dir}/{name}", tmp_path / name)
    return loadfn(tmp_path / name)


def test_run_cloud_job(s3_storage, tmp_path, monkeypatch):
    from jobflow_remote.jobs.run import run_cloud_job
    from jobflow_remote.remote.storage import S3Storage
    from jobflow_remote.testing import write_file

    upload_dir = S3Storage.upload_dir
    out_before_upload = []

    def check_upload_dir(self, *args, skip_files):
        assert skip_files == {
            "jfremote_in.json",
            "jfremote_in.json.gz",
            "jfremote_out.json",
        }
        out_before_upload.append(_get_json(self, "jfremote_out.json", tmp_path))
        upload_dir(self, *args, skip_files=skip_files)

    monkeypatch.setattr(S3Storage, "upload_dir", check_upload_dir)

    _upload_job(s3_storage, write_file(42))
    run_cloud_job(s3_storage, RUN_DIR, tmp_path / "container")

    # Before the other files are uploaded, the output file has only the start time.
    # The Runner marks the job as FAILED if the container is killed until then.
    assert [list(out) for out in out_before_upload] == [["start_time"]]
    assert _get_json(s3_storage, "jfremote_out.json", tmp_path)["error"] is None
    assert len(_get_json(s3_storage, "remote_job_data.json", tmp_path)) == 1
    results = io.BytesIO()
    s3_storage.get(f"{RUN_DIR}/results.txt", results)
    assert results.getvalue() == b"42"
    # the local folder is kept
    assert (tmp_path / "container/jf_work/job/results.txt").is_file()


def test_run_cloud_job_errors(s3_storage, tmp_path, monkeypatch):
    from jobflow_remote.jobs.run import run_cloud_job
    from jobflow_remote.remote.storage import S3Storage
    from jobflow_remote.testing import add, always_fails

    _upload_job(s3_storage, always_fails())
    run_cloud_job(s3_storage, RUN_DIR, tmp_path / "failed")
    out = _get_json(s3_storage, "jfremote_out.json", tmp_path)
    assert "This job failed." in out["error"]

    def raise_error(*args, **kwargs):
        raise RuntimeError("FAKE ERROR")

    # the job fails if its files are not uploaded, also if it was successful
    monkeypatch.setattr(S3Storage, "upload_dir", raise_error)
    for job, errors in (
        (add(1, 2), ["FAKE ERROR"]),
        (always_fails(), ["This job failed.", "FAKE ERROR"]),
    ):
        _upload_job(s3_storage, job)
        with pytest.raises(RuntimeError, match="FAKE ERROR"):
            run_cloud_job(s3_storage, RUN_DIR, tmp_path / job.uuid)
        out = _get_json(s3_storage, "jfremote_out.json", tmp_path)
        assert all(error in out["error"] for error in errors)

    for path, match in (("/", "must not be empty"), ("/a/../b", r"\.\.")):
        with pytest.raises(ValueError, match=match):
            run_cloud_job(s3_storage, path, tmp_path)


@pytest.mark.parametrize("prerun_cleanup", [True, False])
def test_run_cloud_job_rerun(s3_storage, tmp_path, monkeypatch, prerun_cleanup):
    from jobflow_remote.jobs import run
    from jobflow_remote.testing import add

    container = tmp_path / "container"
    old_file = container / "jf_work/job/old.txt"

    _upload_job(s3_storage, add(1, 2))
    run.run_cloud_job(s3_storage, RUN_DIR, container)
    old_file.write_text("old")

    # The Runner deletes all the files in the storage only if prerun_cleanup is True
    if prerun_cleanup:
        s3_storage.rmtree(RUN_DIR)
    _upload_job(s3_storage, add(1, 2), prerun_cleanup=prerun_cleanup)
    run.run_cloud_job(s3_storage, RUN_DIR, container)
    assert old_file.exists() is not prerun_cleanup
    assert s3_storage.exists(f"{RUN_DIR}/old.txt") is not prerun_cleanup

    # Without a shared file system the old files are downloaded from the storage
    s3_storage.remove(f"{RUN_DIR}/jfremote_out.json")
    run.run_cloud_job(s3_storage, RUN_DIR, tmp_path / "container_2")
    assert (tmp_path / "container_2/jf_work/job/old.txt").exists() is not prerun_cleanup

    # The scheduler starts the job again. The new attempt starts only from the input.
    old_file.write_text("old")
    s3_storage.put(old_file, f"{RUN_DIR}/old.txt")
    for name in ("container", "container_3"):
        run.run_cloud_job(s3_storage, RUN_DIR, tmp_path / name)
        assert not (tmp_path / name / "jf_work/job/old.txt").exists()
        assert _get_json(s3_storage, "jfremote_out.json", tmp_path)["error"] is None


def test_run_cloud_job_reads_folder_of_earlier_job(s3_storage, tmp_path):
    from jobflow_remote.jobs.run import run_cloud_job
    from jobflow_remote.utils.examples import read_file, write_file

    _upload_job(s3_storage, write_file("hello"), "/jf_work/first")
    run_cloud_job(s3_storage, "/jf_work/first", tmp_path)
    first_dir = tmp_path / "jf_work/first"
    _upload_job(s3_storage, read_file(str(first_dir)), "/jf_work/second")
    run_cloud_job(s3_storage, "/jf_work/second", tmp_path)

    data = _get_json(s3_storage, "remote_job_data.json", tmp_path, "/jf_work/second")
    assert data[0].output == "hello"

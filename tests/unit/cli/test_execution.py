def test_run_cloud(s3_storage, tmp_path, monkeypatch, run_check_cli):
    import json

    from jobflow_remote.cli import execution

    args = []
    monkeypatch.setattr(execution, "run_cloud_job", lambda *a: args.extend(a))
    storage = json.dumps(s3_storage.as_container_dict())
    run_check_cli(["execution", "run-cloud", storage, "/jf_work/job", str(tmp_path)])
    assert args == [s3_storage, "/jf_work/job", str(tmp_path)]

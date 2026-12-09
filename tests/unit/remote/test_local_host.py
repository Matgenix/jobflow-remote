import os
import stat

import pytest


@pytest.mark.skipif(os.geteuid() == 0, reason="root can delete in read-only folders")
def test_rmtree_continues_past_errors(tmp_path) -> None:
    # with raise_on_error=True the deletion goes on past an error, and raises
    # at the end
    from jobflow_remote.remote.host.local import LocalHost

    root = tmp_path / "run_dir"
    locked = root / "locked"
    locked.mkdir(parents=True)
    (locked / "file").write_text("x")
    (root / "other").write_text("y")
    # without write permission, the file inside cannot be removed
    locked.chmod(stat.S_IRUSR | stat.S_IXUSR)
    try:
        with pytest.raises(RuntimeError, match="Error while deleting folder"):
            LocalHost().rmtree(root, raise_on_error=True)
        assert not (root / "other").exists()
        assert (locked / "file").exists()
    finally:
        locked.chmod(stat.S_IRWXU)

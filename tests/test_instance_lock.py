"""Local serve ownership uses a persistent inode, not PID liveness."""

import errno
import os
import selectors
import signal
import subprocess
import sys

import pytest

from papra_suite.instance_lock import InstanceLockError, instance_lock


def test_same_directory_refused_without_changing_metadata(tmp_path):
    path = tmp_path / "serve.lock"
    path.write_text("existing metadata")
    inode = path.stat().st_ino
    with instance_lock(tmp_path):
        with pytest.raises(InstanceLockError, match="already serving"):
            with instance_lock(tmp_path):
                pytest.fail("second owner")
        assert path.read_text() == "existing metadata"
    assert path.exists()
    assert path.stat().st_ino == inode
    with instance_lock(tmp_path):
        pass


def test_independent_directories_and_creation(tmp_path):
    with instance_lock(tmp_path / "one"), instance_lock(tmp_path / "two"):
        assert (tmp_path / "one" / "serve.lock").exists()
        assert (tmp_path / "two" / "serve.lock").exists()


def test_body_exception_releases(tmp_path):
    with pytest.raises(ValueError, match="body"):
        with instance_lock(tmp_path):
            raise ValueError("body")
    with instance_lock(tmp_path):
        pass


def test_filesystem_failure_is_not_contention(tmp_path):
    (tmp_path / "serve.lock").mkdir()
    with pytest.raises(InstanceLockError, match="permissions") as error:
        with instance_lock(tmp_path):
            pytest.fail("unusable lock")
    assert isinstance(error.value.__cause__, OSError)
    assert "already serving" not in str(error.value)


def test_acquisition_failure_closes_noninheritable_descriptor(tmp_path, monkeypatch):
    import papra_suite.instance_lock as module

    descriptors = []

    def fail(fd, operation):
        assert not os.get_inheritable(fd)
        descriptors.append(fd)
        raise OSError(errno.EIO, "private diagnostic must not escape")

    monkeypatch.setattr(module.fcntl, "flock", fail)
    with pytest.raises(InstanceLockError, match="permissions") as error:
        with instance_lock(tmp_path):
            pytest.fail("failed flock")
    assert "private diagnostic" not in str(error.value)
    with pytest.raises(OSError, match="Bad file descriptor"):
        os.fstat(descriptors[0])


@pytest.mark.parametrize("termination", ["exit", "sigkill"])
def test_process_death_releases_without_unlink(tmp_path, termination):
    code = '''
import sys
from pathlib import Path
from papra_suite.instance_lock import instance_lock
with instance_lock(Path(sys.argv[1])):
    print("locked", flush=True)
    sys.stdin.readline()
    # Deliberately bypass context-manager cleanup.
    import os
    os._exit(7)
'''
    child = subprocess.Popen(
        [sys.executable, "-c", code, str(tmp_path)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
    )
    try:
        with selectors.DefaultSelector() as ready:
            ready.register(child.stdout, selectors.EVENT_READ)
            assert ready.select(timeout=10), "child did not acquire lock"
        assert child.stdout.readline() == "locked\n"
        inode = (tmp_path / "serve.lock").stat().st_ino
        with pytest.raises(InstanceLockError, match="already serving"):
            with instance_lock(tmp_path):
                pytest.fail("cross-process second owner")
        if termination == "sigkill":
            child.send_signal(signal.SIGKILL)
        else:
            child.stdin.write("exit\n")
            child.stdin.flush()
        assert child.wait(timeout=10) == (-signal.SIGKILL if termination == "sigkill" else 7)
        with instance_lock(tmp_path):
            assert (tmp_path / "serve.lock").stat().st_ino == inode
    finally:
        if child.poll() is None:
            child.kill()
        child.wait(timeout=10)
        child.stdin.close()
        child.stdout.close()

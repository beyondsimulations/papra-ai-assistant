"""Advisory, process-lifetime ownership for one local DATA_DIR."""

import errno
import fcntl
from contextlib import contextmanager
from pathlib import Path


class InstanceLockError(RuntimeError):
    """Serve could not acquire exclusive ownership; safe to show on stderr."""


class InstanceLockBusy(InstanceLockError):
    """An existing flock owner prevents exclusive ownership."""


@contextmanager
def instance_lock(data_dir: Path):
    """Hold a nonblocking flock on a persistent inode; never unlink or truncate it.

    Python opens descriptors noninheritable. Closing releases ownership, including
    after exceptions; the kernel also releases it on process death. No PID or
    metadata is needed to decide ownership.
    """
    try:
        data_dir.mkdir(parents=True, exist_ok=True)
        lock_file = (data_dir / "serve.lock").open("a")
    except OSError as error:
        raise InstanceLockError(
            "cannot open DATA_DIR/serve.lock; check DATA_DIR permissions and filesystem"
        ) from error
    with lock_file:
        try:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            if error.errno in (errno.EACCES, errno.EAGAIN):
                raise InstanceLockBusy(
                    "another instance is already serving this DATA_DIR; stop it or use a "
                    "different DATA_DIR. Do not delete serve.lock"
                ) from error
            raise InstanceLockError(
                "cannot lock DATA_DIR/serve.lock; check permissions and filesystem flock support"
            ) from error
        yield

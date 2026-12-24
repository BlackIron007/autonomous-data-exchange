"""Local filesystem coordination for encrypted vault mutations."""

import contextlib
import errno
import os
import secrets
import time
from collections.abc import Iterator
from pathlib import Path

_LOCK_TIMEOUT = 5.0


class VaultDurabilityError(RuntimeError):
    """The new envelope is visible but the directory update could not be synced."""


class VaultLockTimeoutError(TimeoutError):
    """Another writer held the lock past the acquisition deadline."""


def _acquire(fd: int) -> None:
    deadline = time.monotonic() + _LOCK_TIMEOUT
    while True:
        try:
            if os.name == "nt":
                import msvcrt

                # A Windows byte-range lock may extend beyond the empty file's end.
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return
        except OSError as exc:
            if exc.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                raise
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise VaultLockTimeoutError("Timed out waiting for the vault writer. Retry later.")
        time.sleep(min(remaining, 0.05))


@contextlib.contextmanager
def mutation_lock(path: Path) -> Iterator[None]:
    """Use a separate open per writer. Never unlink the shared lock inode."""
    try:
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        lock = path.with_name(path.name + ".lock")
        flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(lock, flags, 0o600)
        try:
            _acquire(fd)
            if path.is_symlink():
                raise ValueError("Cannot replace a symbolic link")
            yield
        finally:
            # Closing the descriptor releases the kernel lock, including on process exit.
            os.close(fd)
    except (VaultLockTimeoutError, VaultDurabilityError):
        raise
    except Exception:
        raise RuntimeError(
            "Cannot confirm the encrypted vault update. Check the original master key, file "
            "integrity, permissions and free disk space. Reopen and verify before retrying."
        ) from None


def _private_opener(name: str, flags: int) -> int:
    if os.name != "nt":
        return os.open(name, flags, 0o600)

    # Windows ignores POSIX owner bits. Protect the DACL at creation, before any write.
    import msvcrt

    import win32api
    import win32con
    import win32file
    import win32security as security

    token = security.OpenProcessToken(win32api.GetCurrentProcess(), win32con.TOKEN_QUERY)
    try:
        user, _ = security.GetTokenInformation(token, security.TokenUser)
    finally:
        token.Close()
    sid = security.ConvertSidToStringSid(user)
    attrs = security.SECURITY_ATTRIBUTES()
    attrs.SECURITY_DESCRIPTOR = security.ConvertStringSecurityDescriptorToSecurityDescriptor(
        f"D:P(A;;FA;;;{sid})", security.SDDL_REVISION_1
    )
    handle = win32file.CreateFile(
        name,
        win32file.GENERIC_WRITE,
        0,
        attrs,
        win32file.CREATE_NEW,
        win32file.FILE_ATTRIBUTE_NORMAL,
        None,
    )
    fd = msvcrt.open_osfhandle(int(handle), os.O_WRONLY | os.O_BINARY)
    handle.Detach()  # The CRT descriptor now owns the handle.
    return fd


def _sync_directory(directory: Path) -> None:
    if os.name == "nt":
        # Python's Windows file sync does not provide a directory durability barrier.
        return
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def replace_envelope(path: Path, encrypted: bytes) -> None:
    """Publish only a fully synced encrypted sibling, while holding mutation_lock."""
    temp = path.with_name(f".{path.name}.{secrets.token_hex(16)}.tmp")
    created = False
    try:
        with open(temp, "xb", opener=_private_opener) as stream:
            created = True
            if stream.write(encrypted) != len(encrypted):
                raise OSError("Incomplete encrypted vault write")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp, path)
    except BaseException:
        if created:
            with contextlib.suppress(OSError):
                temp.unlink()
        raise
    try:
        _sync_directory(path.parent)
    except Exception:
        raise VaultDurabilityError(
            "Vault replaced but durability is uncertain. Reopen and verify before retrying."
        ) from None

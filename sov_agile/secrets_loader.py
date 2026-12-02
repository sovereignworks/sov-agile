"""Load secrets exclusively from private regular files."""
import errno
import os
import stat


def _validate_file(path, st):
    if stat.S_ISLNK(st.st_mode):
        raise PermissionError(f"secret file {path} must not be a symlink")
    if not stat.S_ISREG(st.st_mode):
        raise PermissionError(f"secret file {path} must be a regular file")
    mode = stat.S_IMODE(st.st_mode)
    if mode & 0o077:
        raise PermissionError(
            f"insecure mode {oct(mode)} on secret file {path}; require 0400 or 0600")


def load_secret_file(env_name: str, *, file_path: str | None = None,
                     required: bool = True, cred_name: str | None = None) -> str | None:
    if os.environ.get(env_name):
        raise ValueError(
            f"{env_name} must not be passed in environment; "
            f"use {env_name}_FILE or CREDENTIALS_DIRECTORY")
    path = file_path or os.environ.get(f"{env_name}_FILE", "").strip()
    if not path:
        cred_dir = os.environ.get('CREDENTIALS_DIRECTORY')
        if cred_dir:
            candidate = os.path.join(cred_dir, cred_name or env_name.lower())
            if os.path.lexists(candidate):
                path = candidate
    if not path:
        if required:
            raise ValueError(f"missing secret file for {env_name}")
        return None

    before = os.lstat(path)
    _validate_file(path, before)
    flags = os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0)
    # Avoid blocking if a regular file is replaced with a FIFO before open.
    flags |= getattr(os, 'O_NONBLOCK', 0)
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise PermissionError(f"secret file {path} must not be a symlink") from None
        raise
    try:
        opened = os.fstat(fd)
        _validate_file(path, opened)
        if (before.st_dev, before.st_ino) != (opened.st_dev, opened.st_ino):
            raise PermissionError('secret file changed while opening')
        with os.fdopen(fd, 'r', encoding='utf-8', newline='', closefd=False) as stream:
            secret = stream.read().rstrip('\r\n')
    finally:
        os.close(fd)
    if not secret:
        raise ValueError(f"empty secret file for {env_name}")
    return secret

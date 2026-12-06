from __future__ import annotations

import mmap
import os
import pathlib
from collections.abc import Iterator
from typing import TYPE_CHECKING, Any
from urllib.parse import quote, unquote

from zict.common import ZictBase, locked

if TYPE_CHECKING:
    from fsspec import AbstractFileSystem


class File(ZictBase[str, bytes]):
    """Mutable Mapping interface to a directory

    Keys must be strings, values must be buffers

    Note this shouldn't be used for interprocess persistence, as keys
    are cached in memory.

    Parameters
    ----------
    directory: str
        Directory to write to. If it already exists, existing files will be imported as
        mapping elements. If it doesn't exists, it will be created. May also be an
        ``fsspec`` URL (e.g. ``"memory://my-store"`` or ``"s3://bucket/prefix"``).
    memmap: bool (optional)
        If True, use `mmap` for reading. Defaults to False. Not supported with
        ``fsspec`` filesystems.
    fs: fsspec.AbstractFileSystem (optional)
        Optional ``fsspec`` filesystem instance to read and write files with instead
        of the local filesystem.
    storage_options: dict (optional)
        Keyword arguments forwarded to ``fsspec.core.url_to_fs`` when resolving
        ``directory``. Cannot be combined with ``fs``.

    Notes
    -----
    If you call methods of this class from multiple threads, access will be fast as long
    as atomic disk access such as ``open``, ``os.fstat``, and ``os.remove`` is fast.
    This is not always the case, e.g. in case of slow network mounts or spun-down
    magnetic drives.
    Bytes read/write in the files is not protected by locks; this could cause failures
    on Windows, NFS, and in general whenever it's not OK to delete a file while there
    are file descriptors open on it.

    Examples
    --------
    >>> z = File('myfile')  # doctest: +SKIP
    >>> z['x'] = b'123'  # doctest: +SKIP
    >>> z['x']  # doctest: +SKIP
    b'123'

    Also supports writing lists of bytes objects

    >>> z['y'] = [b'123', b'4567']  # doctest: +SKIP
    >>> z['y']  # doctest: +SKIP
    b'1234567'

    Or anything that can be used with file.write, like a memoryview

    >>> z['data'] = np.ones(5).data  # doctest: +SKIP
    """

    directory: str
    memmap: bool
    fs: AbstractFileSystem | None
    filenames: dict[str, str]
    _inc: int

    def __init__(
        self,
        directory: str | pathlib.Path,
        memmap: bool = False,
        fs: AbstractFileSystem | None = None,
        storage_options: dict[str, Any] | None = None,
    ):
        super().__init__()
        self.memmap = memmap
        self.filenames = {}
        self._inc = 0

        dir_str = str(directory)
        if fs is not None and storage_options is not None:
            raise ValueError("Cannot specify both 'fs' and 'storage_options'")

        if fs is not None or storage_options is not None or "://" in dir_str:
            if memmap:
                raise ValueError("memmap=True is not supported with fsspec filesystems")
            if fs is None:
                from fsspec.core import url_to_fs

                self.fs, self.directory = url_to_fs(dir_str, **(storage_options or {}))
            else:
                self.fs = fs
                self.directory = fs._strip_protocol(dir_str)
        else:
            self.fs = None
            self.directory = dir_str

        if self.fs is None:
            if not os.path.exists(self.directory):
                os.makedirs(self.directory, exist_ok=True)
            else:
                for fn in os.listdir(self.directory):
                    self.filenames[self._unsafe_key(fn)] = fn
                    self._inc += 1
        else:
            if not self.fs.exists(self.directory):
                self.fs.makedirs(self.directory, exist_ok=True)
            else:
                dir_norm = self.directory.rstrip(self.fs.sep)
                for entry in self.fs.ls(self.directory, detail=False):
                    if entry.rstrip(self.fs.sep) == dir_norm:
                        continue
                    fn = entry.rsplit(self.fs.sep, 1)[-1]
                    if fn:
                        self.filenames[self._unsafe_key(fn)] = fn
                        self._inc += 1

    def _join(self, fn: str) -> str:
        if self.fs is None:
            return os.path.join(self.directory, fn)
        base = self.directory.rstrip(self.fs.sep)
        return f"{base}{self.fs.sep}{fn}" if base else fn

    def _safe_key(self, key: str) -> str:
        """Escape key so that it is usable on all filesystems.

        Append to the filenames a unique suffix that changes every time this method is
        called. This prevents race conditions when another thread accesses the same
        key, e.g. ``__setitem__`` on one thread and ``__getitem__`` on another.
        """
        # `#` is escaped by quote and is supported by most file systems
        key = quote(key, safe="") + f"#{self._inc}"
        self._inc += 1
        return key

    @staticmethod
    def _unsafe_key(key: str) -> str:
        """Undo the escaping done by _safe_key()"""
        key = key.split("#")[0]
        return unquote(key)

    def __str__(self) -> str:
        return f"<File: {self.directory}, {len(self)} elements>"

    __repr__ = __str__

    @locked
    def __getitem__(self, key: str) -> bytearray | memoryview:
        path = self._join(self.filenames[key])

        # distributed.protocol.numpy.deserialize_numpy_ndarray makes sure that, if the
        # numpy array was writeable before serialization, remains writeable afterwards.
        # If it receives a read-only buffer (e.g. from fh.read() or from a mmap to a
        # read-only file descriptor), it performs an expensive memcpy.
        # Note that this is a dask-specific feature; vanilla pickle.loads will instead
        # return an array with flags.writeable=False.

        if self.fs is not None:
            with self.fs.open(path, "rb") as fh, self.unlock():
                data = fh.read()
            return bytearray(data)
        elif self.memmap:
            with open(path, "r+b") as fh:
                return memoryview(mmap.mmap(fh.fileno(), 0))
        else:
            with open(path, "rb") as fh:
                size = os.fstat(fh.fileno()).st_size
                buf = bytearray(size)
                with self.unlock():
                    nread = fh.readinto(buf)
                assert nread == size
                return buf

    @locked
    def __setitem__(
        self,
        key: str,
        value: (
            bytes
            | bytearray
            | memoryview
            | list[bytes | bytearray | memoryview]
            | tuple[bytes | bytearray | memoryview, ...]
        ),
    ) -> None:
        self.discard(key)
        fn = self._safe_key(key)
        path = self._join(fn)
        if self.fs is not None:
            with self.fs.open(path, "wb") as fh, self.unlock():
                if isinstance(value, (tuple, list)):
                    for chunk in value:
                        fh.write(chunk)
                else:
                    fh.write(value)
        else:
            with open(path, "wb") as fh, self.unlock():
                if isinstance(value, (tuple, list)):
                    fh.writelines(value)
                else:
                    fh.write(value)

        if key in self.filenames:
            # Race condition: two calls to __setitem__ from different threads on the
            # same key at the same time
            if self.fs is not None:
                self.fs.rm(path)
            else:
                os.remove(path)
        else:
            self.filenames[key] = fn

    def __contains__(self, key: object) -> bool:
        return key in self.filenames

    def __iter__(self) -> Iterator[str]:
        return iter(self.filenames)

    @locked
    def __delitem__(self, key: str) -> None:
        fn = self.filenames.pop(key)
        path = self._join(fn)
        if self.fs is not None:
            self.fs.rm(path)
        else:
            os.remove(path)

    def __len__(self) -> int:
        return len(self.filenames)

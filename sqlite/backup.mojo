"""Online SQLite Backup API wrapper (``sqlite3_backup_*``).

Safely copies a live SQLite database (including ``:memory:`` databases) to
another ``Database`` connection without blocking readers, either in one shot
(``db.backup_to(dest)``) or incrementally page-by-page (``Backup``).
"""

from std.memory import ArcPointer

from .cache import _ConnState
from .error import (
    SQLITE_OK,
    SQLITE_DONE,
    SQLITE_BUSY,
    SQLITE_LOCKED,
    sqlite_error,
)


struct Backup(Movable):
    """RAII handle for an incremental SQLite online backup.

    Example::

        var backup = src.start_backup(dest)
        while not backup.step(pages=64):
            print("progress:", backup.progress())
        backup.finish()
    """

    var _dest_conn: ArcPointer[_ConnState]
    var _src_conn: ArcPointer[_ConnState]
    var _handle: Int
    var _finished: Bool

    def __init__(
        out self,
        dest_conn: ArcPointer[_ConnState],
        src_conn: ArcPointer[_ConnState],
        dest_name: StringSpan = "main",
        src_name: StringSpan = "main",
    ) raises:
        """Initialize an online backup from ``src_conn`` into ``dest_conn``."""
        self._dest_conn = dest_conn.copy()
        self._src_conn = src_conn.copy()
        self._handle = (
            self._dest_conn[]
            .ffi[]
            .backup_init(
                self._dest_conn[].handle,
                dest_name,
                self._src_conn[].handle,
                src_name,
            )
        )
        self._finished = False

    def __deinit__(deinit self):
        """Release the ``sqlite3_backup`` handle if not already finished."""
        if not self._finished and self._handle != 0:
            _ = self._dest_conn[].ffi[].backup_finish(self._handle)

    def step(mut self, pages: Int = -1) raises -> Bool:
        """Copy up to ``pages`` pages (``-1`` copies all remaining pages).

        Returns:
            ``True`` when the backup has completed (``SQLITE_DONE``),
            ``False`` when more pages remain (``SQLITE_OK``, ``SQLITE_BUSY``,
            or ``SQLITE_LOCKED``).

        Raises:
            Error: On a fatal backup I/O or destination error.
        """
        if self._finished:
            return True
        var rc = Int(self._dest_conn[].ffi[].backup_step(self._handle, pages))
        if rc == SQLITE_DONE:
            return True
        if rc == SQLITE_OK or rc == SQLITE_BUSY or rc == SQLITE_LOCKED:
            return False
        raise sqlite_error(
            rc,
            "sqlite3_backup_step failed",
            self._dest_conn[].ffi[].errmsg(self._dest_conn[].handle),
            self._dest_conn[].ffi[].extended_errcode(self._dest_conn[].handle),
        )

    def remaining(self) -> Int:
        """Return the number of pages still remaining to copy."""
        if self._finished or self._handle == 0:
            return 0
        return self._dest_conn[].ffi[].backup_remaining(self._handle)

    def page_count(self) -> Int:
        """Return the total page count of the source database."""
        if self._finished or self._handle == 0:
            return 0
        return self._dest_conn[].ffi[].backup_pagecount(self._handle)

    def progress(self) -> Float64:
        """Return completion ratio in ``[0.0, 1.0]``."""
        var total = self.page_count()
        if total <= 0:
            return 1.0 if self._finished else 0.0
        var done = total - self.remaining()
        return Float64(done) / Float64(total)

    def finish(mut self) raises:
        """Finalize the backup handle and check for any deferred errors."""
        if self._finished:
            return
        self._finished = True
        var rc = Int(self._dest_conn[].ffi[].backup_finish(self._handle))
        self._handle = 0
        if rc != SQLITE_OK:
            raise sqlite_error(
                rc,
                "sqlite3_backup_finish failed",
                self._dest_conn[].ffi[].errmsg(self._dest_conn[].handle),
                self._dest_conn[]
                .ffi[]
                .extended_errcode(self._dest_conn[].handle),
            )

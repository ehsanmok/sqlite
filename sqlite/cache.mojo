"""Re-entrant LRU prepared-statement cache for ``Database``.

Caches compiled ``sqlite3_stmt*`` handles (prepared with
``SQLITE_PREPARE_PERSISTENT``) keyed by SQL text.

Design properties:

- **Re-entrant**: ``acquire(sql)`` pops the handle out of the idle pool while a
  ``Statement`` owns it; nested or overlapping queries with the same SQL safely
  compile an independent handle rather than aliasing the same ``sqlite3_stmt*``.
- **Move-safe & leak-free**: owned through ``ArcPointer[StatementCache]`` so
  moving ``Database`` never invalidates active ``Statement``s, and closing the
  database marks the cache closed so late-returning statements finalize cleanly.
- **O(1) hit lookup**: backed by ``Dict[String, Int]`` into a bounded slot
  array with LRU eviction when full.
"""

from std.collections import Dict

from .error import SQLITE_OK, SQLITE_PREPARE_PERSISTENT
from .ffi import Sqlite3FFI


struct StatementCache(Movable):
    """Fixed-capacity LRU cache of compiled ``sqlite3_stmt*`` handles."""

    var _ffi: Sqlite3FFI
    var _capacity: Int
    var _keys: List[String]
    var _handles: List[Int]
    var _in_use: List[Bool]
    var _last_used: List[Int]
    var _index: Dict[String, Int]
    var _last_slot: Int
    var _tick: Int
    var _hits: Int
    var _misses: Int
    var _closed: Bool

    def __init__(out self, ffi: Sqlite3FFI, capacity: Int = 64):
        """Create a statement cache holding up to ``capacity`` idle statements.
        """
        self._ffi = ffi.copy()
        self._capacity = capacity if capacity > 0 else 0
        self._keys = List[String](capacity=self._capacity)
        self._handles = List[Int](capacity=self._capacity)
        self._in_use = List[Bool](capacity=self._capacity)
        self._last_used = List[Int](capacity=self._capacity)
        self._index = Dict[String, Int]()
        self._last_slot = -1
        self._tick = 0
        self._hits = 0
        self._misses = 0
        self._closed = False

    def __deinit__(deinit self):
        """Finalize any remaining idle cached statements."""
        for i in range(len(self._handles)):
            if self._handles[i] != 0 and not self._in_use[i]:
                self._ffi.finalize(self._handles[i])

    def acquire(mut self, db: Int, sql: StringSpan) raises -> Tuple[Int, Int]:
        """Return ``(sqlite3_stmt*, slot)`` from cache or compile a new one."""
        if not self._closed and self._capacity > 0:
            # MRU fast path: zero String allocation, zero Dict hashing.
            var ls = self._last_slot
            if (
                ls >= 0
                and ls < len(self._handles)
                and self._handles[ls] != 0
                and not self._in_use[ls]
                and StringSpan(self._keys[ls]) == sql
            ):
                self._in_use[ls] = True
                self._hits += 1
                return (self._handles[ls], ls)

            var key = String(sql)
            var slot_opt = self._index.get(key)
            if slot_opt:
                var slot = slot_opt.value()
                if self._handles[slot] != 0 and not self._in_use[slot]:
                    self._in_use[slot] = True
                    self._last_slot = slot
                    self._hits += 1
                    return (self._handles[slot], slot)

        self._misses += 1
        var flags = UInt32(
            SQLITE_PREPARE_PERSISTENT
        ) if self._capacity > 0 else UInt32(0)
        return (self._ffi.prepare_v3(db, sql, flags), -1)

    def release(mut self, sql: String, handle: Int, slot: Int = -1):
        """Return a finished ``sqlite3_stmt*`` to the cache (or finalize it)."""
        if handle == 0:
            return
        if self._closed or self._capacity <= 0:
            if (
                slot >= 0
                and slot < len(self._handles)
                and self._handles[slot] == handle
            ):
                self._handles[slot] = 0
                self._in_use[slot] = False
            self._ffi.finalize(handle)
            return
        # Reset statement and clear bound parameters before pooling.
        var rc_reset = self._ffi.reset(handle)
        var rc_clear = self._ffi.clear_bindings(handle)
        if Int(rc_reset) != SQLITE_OK or Int(rc_clear) != SQLITE_OK:
            if (
                slot >= 0
                and slot < len(self._handles)
                and self._handles[slot] == handle
            ):
                var old_k = self._keys[slot]
                self._handles[slot] = 0
                self._in_use[slot] = False
                self._keys[slot] = String("")
                self._last_used[slot] = 0
                try:
                    _ = self._index.pop(old_k)
                except:
                    pass
                if self._last_slot == slot:
                    self._last_slot = -1
            self._ffi.finalize(handle)
            return

        self._tick += 1

        # O(1) slot return fast path: zero Dict hashing, zero String copy!
        if (
            slot >= 0
            and slot < len(self._handles)
            and self._handles[slot] == handle
        ):
            self._in_use[slot] = False
            self._last_used[slot] = self._tick
            self._last_slot = slot
            return

        # Re-entrant extra copy of an already-cached SQL: finalize it.
        if sql in self._index:
            self._ffi.finalize(handle)
            return

        # Reuse any empty slot first.
        for i in range(len(self._handles)):
            if self._handles[i] == 0:
                self._keys[i] = sql
                self._handles[i] = handle
                self._in_use[i] = False
                self._last_used[i] = self._tick
                self._index[sql] = i
                self._last_slot = i
                return

        # Grow up to capacity.
        if len(self._handles) < self._capacity:
            var new_slot = len(self._handles)
            self._keys.append(sql)
            self._handles.append(handle)
            self._in_use.append(False)
            self._last_used.append(self._tick)
            self._index[sql] = new_slot
            self._last_slot = new_slot
            return

        # Evict least-recently-used idle slot.
        var victim = -1
        var oldest = self._tick + 1
        for i in range(len(self._last_used)):
            if not self._in_use[i] and self._last_used[i] < oldest:
                oldest = self._last_used[i]
                victim = i
        if victim < 0:
            # All slots currently checked out: finalize instead of evicting in-use.
            self._ffi.finalize(handle)
            return
        var old_key = self._keys[victim]
        var old_handle = self._handles[victim]
        try:
            _ = self._index.pop(old_key)
        except:
            pass
        self._ffi.finalize(old_handle)

        self._keys[victim] = sql
        self._handles[victim] = handle
        self._in_use[victim] = False
        self._last_used[victim] = self._tick
        self._index[sql] = victim
        self._last_slot = victim

    def clear(mut self):
        """Finalize and remove all idle cached statements."""
        for i in range(len(self._handles)):
            if self._handles[i] != 0 and not self._in_use[i]:
                var old_key = self._keys[i]
                self._ffi.finalize(self._handles[i])
                self._handles[i] = 0
                self._keys[i] = String("")
                self._last_used[i] = 0
                try:
                    _ = self._index.pop(old_key)
                except:
                    pass
        self._last_slot = -1

    def close(mut self):
        """Mark the cache closed and finalize all idle cached statements."""
        self.clear()
        self._closed = True

    def size(self) -> Int:
        """Number of idle statements currently held in the cache."""
        var n = 0
        for i in range(len(self._handles)):
            if self._handles[i] != 0 and not self._in_use[i]:
                n += 1
        return n

    def capacity(self) -> Int:
        """Maximum number of cached statements."""
        return self._capacity

    def hits(self) -> Int:
        """Total cache hits since connection open."""
        return self._hits

    def misses(self) -> Int:
        """Total cache misses since connection open."""
        return self._misses


struct _ConnState(Movable):
    """Shared RAII owner of a ``sqlite3*`` connection and its statement cache.

    Owned via ``ArcPointer[_ConnState]`` by ``Database`` and retained by every
    derived handle (``Statement``, ``Transaction``, ``Savepoint``, ``Backup``,
    ``Table[T]``, ``Query[T]``, ``Migrator``) so Mojo's ASAP destruction of a
    ``Database`` variable can never close the C connection prematurely.
    """

    var handle: Int
    var ffi: Sqlite3FFI
    var cache: StatementCache

    def __init__(
        out self,
        handle: Int,
        ffi: Sqlite3FFI,
        cache_capacity: Int = 64,
    ):
        self.handle = handle
        self.ffi = ffi.copy()
        self.cache = StatementCache(ffi, capacity=cache_capacity)

    def __deinit__(deinit self):
        self.cache.close()
        if self.handle != 0:
            _ = self.ffi.close(self.handle)

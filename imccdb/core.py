"""
MVCC key/value engine for Python 3.15 (uses the built-in frozendict).

Properties:
- Single event-loop ownership.
- Immutable database roots using frozendict.
- Snapshot reads and historical views.
- Conditional writes.
- Serializable conflict detection.
- JSON checkpoint persistence on orderly shutdown.
"""

from __future__ import annotations

import asyncio
import json
import math
import os
import tempfile
from copy import deepcopy
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Any, Hashable, Mapping


MISSING = object()
_DELETE = object()


def _immutable(data: Mapping[Any, Any]) -> frozendict:
    """Create an independent immutable mapping."""
    return frozendict(data)


class SerializationError(RuntimeError):
    pass


class TransactionStateError(RuntimeError):
    pass


class DatabaseClosedError(RuntimeError):
    pass


class HistoryUnavailableError(LookupError):
    pass


class PersistenceError(ValueError):
    pass


class IsolationLevel(str, Enum):
    READ_COMMITTED = "read_committed"
    REPEATABLE_READ = "repeatable_read"
    SNAPSHOT = "snapshot"
    SERIALIZABLE = "serializable"


class TransactionState(str, Enum):
    ACTIVE = "active"
    COMMITTING = "committing"
    COMMITTED = "committed"
    ABORTED = "aborted"


@dataclass(frozen=True, slots=True)
class Version:
    commit_id: int
    value: Any
    deleted: bool = False


@dataclass(frozen=True, slots=True)
class Snapshot:
    commit_id: int
    data: frozendict

    def get(self, key: Hashable, default: Any = None) -> Any:
        return deepcopy(self.data.get(key, default))

    def as_dict(self) -> dict:
        return deepcopy(dict(self.data))


@dataclass(frozen=True, slots=True)
class Change:
    key: Hashable
    before: Any
    after: Any
    existed_before: bool
    exists_after: bool


def _validate_key(key: Hashable) -> Hashable:
    if key is None:
        raise ValueError("None is not a valid key")

    try:
        hash(key)
    except TypeError as exc:
        raise TypeError(f"unhashable key: {key!r}") from exc

    return key


class Database:
    def __init__(self) -> None:
        self._root: frozendict = _immutable({})
        self._history: dict[Hashable, list[Version]] = {}
        self._id = 0
        self._closed = False
        self._active: set[Transaction] = set()
        self._history_floor = 0

    @property
    def current_commit_id(self) -> int:
        return self._id

    @property
    def closed(self) -> bool:
        return self._closed

    def _check_open(self) -> None:
        if self._closed:
            raise DatabaseClosedError("database closed")

    def transaction(
        self,
        isolation: IsolationLevel = IsolationLevel.SERIALIZABLE,
    ) -> Transaction:
        self._check_open()

        if not isinstance(isolation, IsolationLevel):
            raise ValueError("invalid isolation level")

        transaction = Transaction(self, isolation)
        self._active.add(transaction)
        return transaction

    def _visible(self, key: Hashable, target: int) -> Version | None:
        for version in reversed(self._history.get(key, ())):
            if version.commit_id <= target:
                return version
        return None

    def snapshot_at(self, commit_id: int | None = None) -> Snapshot:
        self._check_open()

        target = self._id if commit_id is None else commit_id

        if (
            type(target) is not int
            or not self._history_floor <= target <= self._id
        ):
            raise HistoryUnavailableError(
                "snapshot unavailable or outside retained history"
            )

        data: dict[Hashable, Any] = {}

        for key in self._history:
            version = self._visible(key, target)

            if version is not None and not version.deleted:
                data[key] = deepcopy(version.value)

        return Snapshot(target, _immutable(data))

    def diff(
        self,
        earlier: int,
        later: int | None = None,
    ) -> tuple[Change, ...]:
        before = self.snapshot_at(earlier).as_dict()
        after = self.snapshot_at(later).as_dict()

        changes: list[Change] = []

        for key in before.keys() | after.keys():
            existed_before = key in before
            exists_after = key in after

            if (
                existed_before
                and exists_after
                and type(before[key]) is type(after[key])
                and before[key] == after[key]
            ):
                continue

            changes.append(
                Change(
                    key=key,
                    before=deepcopy(before.get(key)),
                    after=deepcopy(after.get(key)),
                    existed_before=existed_before,
                    exists_after=exists_after,
                )
            )

        return tuple(changes)

    def key_history(self, key: Hashable) -> tuple[Version, ...]:
        _validate_key(key)
        # Copy so callers cannot mutate committed values.
        return deepcopy(tuple(self._history.get(key, ())))

    def collect_garbage(self) -> int:
        floor = min(
            (tx.start_commit_id for tx in self._active),
            default=self._id,
        )

        removed = 0

        for key, versions in list(self._history.items()):
            keep_from = 0

            for index, version in enumerate(versions):
                if version.commit_id <= floor:
                    keep_from = index
                else:
                    break

            if keep_from:
                removed += keep_from
                self._history[key] = versions[keep_from:]

        self._history_floor = max(self._history_floor, floor)
        return removed

    async def close(self) -> None:
        if self._closed:
            return

        self._closed = True

        for transaction in tuple(self._active):
            transaction._aborted_by_close = True
            transaction._abort()


class Transaction:
    def __init__(
        self,
        database: Database,
        isolation: IsolationLevel,
    ) -> None:
        self.db = database
        self.isolation = isolation
        self.start_commit_id = database.current_commit_id
        self.state = TransactionState.ACTIVE
        self.read_set: dict[Hashable, Version | None] = {}
        self.write_set: dict[Hashable, Any] = {}
        # Versions that compare_and_set decisions depend on.
        self._guards: dict[Hashable, Version | None] = {}
        self._aborted_by_close = False

    def _check(self) -> None:
        if self.state is not TransactionState.ACTIVE:
            raise TransactionStateError(self.state.value)

        self.db._check_open()

    def _read_version(self, key: Hashable) -> Version | None:
        # The first read of a key is cached for the whole transaction.
        # READ_COMMITTED takes it from the latest commit at that moment,
        # the other levels from the transaction's starting snapshot.
        if key not in self.read_set:
            target = (
                self.db.current_commit_id
                if self.isolation is IsolationLevel.READ_COMMITTED
                else self.start_commit_id
            )
            self.read_set[key] = self.db._visible(key, target)

        return self.read_set[key]

    async def get(self, key: Hashable, default: Any = None) -> Any:
        self._check()
        _validate_key(key)

        if key in self.write_set:
            value = self.write_set[key]
            return default if value is _DELETE else deepcopy(value)

        version = self._read_version(key)

        if version is None or version.deleted:
            return default

        return deepcopy(version.value)

    async def set(self, key: Hashable, value: Any) -> None:
        self._check()
        _validate_key(key)
        self.write_set[key] = deepcopy(value)

    async def delete(self, key: Hashable) -> None:
        self._check()
        _validate_key(key)
        self.write_set[key] = _DELETE

    async def compare_and_set(
        self,
        key: Hashable,
        expected: Any,
        replacement: Any,
        *,
        missing: bool = False,
    ) -> bool:
        self._check()
        _validate_key(key)

        own_write = key in self.write_set
        observed = None if own_write else self._read_version(key)
        marker = object()
        actual = await self.get(key, marker)

        matches = (
            actual is marker
            if missing
            else actual is not marker and actual == expected
        )

        if matches:
            await self.set(key, replacement)

            if not own_write:
                self._guards.setdefault(key, observed)

        return matches

    def _check_conflicts(self) -> None:
        # A successful compare_and_set must still hold at commit time.
        for key, observed in self._guards.items():
            if self.db._root.get(key) is not observed:
                raise SerializationError(f"conditional write lost on {key!r}")

        # A read-only transaction serializes at its starting snapshot.
        if (
            self.isolation is IsolationLevel.READ_COMMITTED
            or not self.write_set
        ):
            return

        # Snapshot levels: first committer wins on write-write conflicts.
        keys = set(self.write_set)

        if self.isolation is IsolationLevel.SERIALIZABLE:
            keys |= self.read_set.keys()

        for key in keys:
            latest = self.db._root.get(key)

            if latest is not None and latest.commit_id > self.start_commit_id:
                raise SerializationError(f"conflict on {key!r}")

    def _abort(self) -> None:
        if self.state is TransactionState.ACTIVE:
            self.state = TransactionState.ABORTED
            self.write_set.clear()
            self.db._active.discard(self)

    async def rollback(self) -> None:
        self._check()
        self._abort()

    async def commit(self) -> int:
        self._check()
        self.state = TransactionState.COMMITTING

        try:
            self._check_conflicts()

            if self.write_set:
                commit_id = self.db._id + 1
                updated = dict(self.db._root)

                prepared = {
                    key: Version(
                        commit_id=commit_id,
                        value=None if value is _DELETE else deepcopy(value),
                        deleted=value is _DELETE,
                    )
                    for key, value in self.write_set.items()
                }

                updated.update(prepared)
                self.db._root = _immutable(updated)

                for key, version in prepared.items():
                    self.db._history.setdefault(key, []).append(version)

                self.db._id = commit_id

            self.state = TransactionState.COMMITTED
            return self.db._id

        except BaseException:
            self.state = TransactionState.ABORTED
            raise

        finally:
            self.write_set.clear()
            self.db._active.discard(self)

    async def __aenter__(self) -> Transaction:
        self._check()
        return self

    async def __aexit__(self, exc_type, exc_value, traceback) -> bool:
        if exc_type is not None:
            self._abort()
        elif self._aborted_by_close:
            # Do not silently discard the block's writes.
            raise DatabaseClosedError("database closed during transaction")
        elif self.state is TransactionState.ACTIVE:
            await self.commit()

        return False


def _encode_key(key: Hashable) -> dict[str, Any]:
    if type(key) is tuple:
        return {
            "type": "tuple",
            "value": [_encode_key(item) for item in key],
        }

    for key_type in (str, bool, int, float):
        if type(key) is key_type:
            if key_type is float and not math.isfinite(key):
                raise PersistenceError("nonfinite key")

            return {
                "type": key_type.__name__,
                "value": key,
            }

    raise PersistenceError(f"unsupported key {key!r}")


def _decode_key(descriptor: Any) -> Hashable:
    if (
        not isinstance(descriptor, dict)
        or set(descriptor) != {"type", "value"}
    ):
        raise PersistenceError("invalid key descriptor")

    kind = descriptor["type"]
    value = descriptor["value"]

    if kind == "tuple":
        if not isinstance(value, list):
            raise PersistenceError("invalid tuple key")
        return tuple(_decode_key(item) for item in value)

    types = {
        "str": str,
        "bool": bool,
        "int": int,
        "float": float,
    }

    expected_type = types.get(kind)

    if expected_type is None or type(value) is not expected_type:
        raise PersistenceError("invalid key")

    if kind == "float" and not math.isfinite(value):
        raise PersistenceError("nonfinite key")

    return value


def _check_json_types(value: Any) -> None:
    """Reject values that would change or fail on a JSON round trip."""
    if value is None or type(value) in (str, bool, int):
        return
    if type(value) is float and math.isfinite(value):
        return
    if type(value) is list:
        for item in value:
            _check_json_types(item)
        return
    if type(value) is dict and all(type(k) is str for k in value):
        for item in value.values():
            _check_json_types(item)
        return
    raise PersistenceError(f"not JSON-safe: {type(value).__name__}")


def _dump(data: Any) -> str:
    try:
        text = json.dumps(data, ensure_ascii=False, allow_nan=False)
        text.encode("utf-8")  # rejects lone surrogates
    except (ValueError, TypeError, RecursionError) as exc:
        raise PersistenceError(f"cannot serialize: {exc}") from exc
    return text


class JSONDatabase(Database):
    """Load at startup and save one JSON checkpoint during orderly shutdown."""

    def __init__(self, path: str | os.PathLike[str]) -> None:
        super().__init__()
        self.path = Path(path)

        if not self.path.exists():
            return

        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))

            if (
                not isinstance(data, dict)
                or set(data) != {"format", "commit_id", "entries"}
                or data["format"] != "imccdb-json-v1"
            ):
                raise PersistenceError("invalid checkpoint")

            commit_id = data["commit_id"]
            entries = data["entries"]

            if (
                type(commit_id) is not int
                or commit_id < 0
                or not isinstance(entries, list)
            ):
                raise PersistenceError("invalid checkpoint header")

            root: dict[Hashable, Version] = {}

            for entry in entries:
                if (
                    not isinstance(entry, dict)
                    or set(entry) != {"key", "value"}
                ):
                    raise PersistenceError("invalid entry")

                key = _decode_key(entry["key"])

                if key in root:
                    raise PersistenceError("duplicate key")

                # Rejects NaN/Infinity, which json.loads accepts.
                self._validate_entry(key, entry["value"])
                root[key] = Version(commit_id=commit_id, value=entry["value"])

            if root and commit_id == 0:
                raise PersistenceError("invalid commit id")

            self._root = _immutable(root)
            self._history = {key: [version] for key, version in root.items()}
            self._id = commit_id
            self._history_floor = commit_id

        except PersistenceError:
            raise
        except (OSError, ValueError, TypeError, KeyError, RecursionError) as exc:
            raise PersistenceError(f"cannot load snapshot: {exc}") from exc

    def _validate_entry(self, key: Hashable, value: Any) -> None:
        try:
            encoded = _encode_key(key)
            _dump([encoded, value])  # also catches cycles
            _check_json_types(value)
        except RecursionError as exc:
            raise PersistenceError("data nested too deeply") from exc

    async def close(self) -> None:
        if self.closed:
            return

        # Save BEFORE closing: if this fails, the database stays open
        # and close() can be retried. There is no await in between.
        self._save()
        await super().close()

    def _save(self) -> None:
        # Check everything first, so that nothing is written if any entry
        # would fail or silently change type on reload.
        for key, version in self._root.items():
            if not version.deleted:
                try:
                    self._validate_entry(key, version.value)
                except PersistenceError as exc:
                    raise PersistenceError(
                        f"cannot save key {key!r}: {exc}"
                    ) from exc

        payload = {
            "format": "imccdb-json-v1",
            "commit_id": self._id,
            "entries": [
                {"key": _encode_key(key), "value": version.value}
                for key, version in self._root.items()
                if not version.deleted
            ],
        }

        temporary_path: Path | None = None

        try:
            text = _dump(payload)
            self.path.parent.mkdir(parents=True, exist_ok=True)

            with tempfile.NamedTemporaryFile(
                "w",
                encoding="utf-8",
                dir=self.path.parent,
                delete=False,
            ) as file:
                temporary_path = Path(file.name)
                file.write(text)
                file.flush()
                os.fsync(file.fileno())

            os.replace(temporary_path, self.path)

        except OSError as exc:
            raise PersistenceError(f"cannot save snapshot: {exc}") from exc

        finally:
            if temporary_path is not None:
                temporary_path.unlink(missing_ok=True)







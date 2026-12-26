"""Tests for the remaining uncovered lines and branches."""
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from imccdb import (Database, JSONDatabase, IsolationLevel, DatabaseClosedError,
                    SerializationError, PersistenceError)


class CoverageTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.dir = Path(directory.name)
        self.path = self.dir / 'db.json'

    async def put(self, db, key, value):
        async with db.transaction() as tx:
            await tx.set(key, value)

    async def test_diff_skips_unchanged_keys(self):
        db = Database()
        await self.put(db, 'same', 1)
        await self.put(db, 'new', 2)
        self.assertEqual([c.key for c in db.diff(1, 2)], ['new'])

    async def test_read_committed_cas_loses_race(self):
        db = Database()
        await self.put(db, 'x', 1)
        a = db.transaction(IsolationLevel.READ_COMMITTED)
        b = db.transaction(IsolationLevel.READ_COMMITTED)
        self.assertTrue(await a.compare_and_set('x', 1, 2))
        self.assertTrue(await b.compare_and_set('x', 1, 3))
        await a.commit()
        with self.assertRaisesRegex(SerializationError, 'conditional write'):
            await b.commit()

    async def test_snapshot_level_write_conflict(self):
        db = Database()
        a = db.transaction(IsolationLevel.SNAPSHOT)
        b = db.transaction(IsolationLevel.SNAPSHOT)
        await a.set('x', 1)
        await b.set('x', 2)
        await a.commit()
        with self.assertRaises(SerializationError):
            await b.commit()

    async def test_close_inside_context_raises(self):
        db = Database()
        with self.assertRaisesRegex(DatabaseClosedError, 'during transaction'):
            async with db.transaction() as tx:
                await tx.set('x', 1)
                await db.close()

    async def test_finite_float_round_trip_and_tombstone(self):
        db = JSONDatabase(self.path)
        await self.put(db, 'f', 1.5)
        await self.put(db, 'gone', 1)
        async with db.transaction() as tx:
            await tx.delete('gone')
        await db.close()
        self.assertEqual(JSONDatabase(self.path).snapshot_at().as_dict(), {'f': 1.5})

    async def test_tuple_value_rejected(self):
        db = JSONDatabase(self.path)
        await self.put(db, 'x', (1, 2))
        with self.assertRaisesRegex(PersistenceError, 'not JSON-safe: tuple'):
            await db.close()
        self.assertFalse(db.closed)

    async def test_entry_missing_value(self):
        self.path.write_text(
            '{"format":"imccdb-json-v1","commit_id":1,"entries":[{}]}')
        with self.assertRaisesRegex(PersistenceError, 'invalid entry'):
            JSONDatabase(self.path)

    async def test_recursion_error_is_wrapped(self):
        db = JSONDatabase(self.path)
        await self.put(db, 'x', [1])
        with patch('imccdb.core._check_json_types', side_effect=RecursionError):
            with self.assertRaisesRegex(PersistenceError, 'nested too deeply'):
                await db.close()
        self.assertFalse(db.closed)

    async def test_failure_before_temporary_file_exists(self):
        blocker = self.dir / 'file'
        blocker.write_text('')
        db = JSONDatabase(blocker / 'db.json')  # parent is a file
        with self.assertRaisesRegex(PersistenceError, 'cannot save'):
            await db.close()
        self.assertFalse(db.closed)


if __name__ == '__main__':
    unittest.main()

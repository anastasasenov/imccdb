"""Targeted public API and checkpoint failure-path coverage."""
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from imccdb import Database, JSONDatabase, PersistenceError, TransactionState
from imccdb.core import _decode_key, _encode_key


class GapTests(unittest.IsolatedAsyncioTestCase):
    async def test_context_explicit_commit_and_abort_noop(self):
        db = Database()
        async with db.transaction() as tx:
            await tx.set('x', 1)
            await tx.commit()
        tx._abort()
        self.assertEqual(tx.state, TransactionState.COMMITTED)

    async def test_checkpoint_close_idempotence(self):
        with tempfile.TemporaryDirectory() as d:
            db = JSONDatabase(Path(d) / 'state.json')
            await db.close()
            await db.close()

    async def test_invalid_key_descriptors(self):
        for descriptor in (None, [], {}, {'type': 'str', 'value': 1},
                           {'type': 'unknown', 'value': 1},
                           {'type': 'tuple', 'value': 1},
                           {'type': 'float', 'value': float('inf')},
                           {'type': 'tuple', 'value': [{'type': 'bogus', 'value': 1}]}):
            with self.subTest(descriptor=descriptor):
                with self.assertRaises(PersistenceError): _decode_key(descriptor)
        with self.assertRaises(PersistenceError): _encode_key(float('inf'))

    async def test_checkpoint_invalid_zero_commit_with_data(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / 'state.json'
            path.write_text(json.dumps({'format':'imccdb-json-v1', 'commit_id':0,
                'entries':[{'key':{'type':'str','value':'x'},'value':1}]}))
            with self.assertRaises(PersistenceError): JSONDatabase(path)

    async def test_save_os_error_keeps_prior_checkpoint(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / 'state.json'
            path.write_text('previous')
            db = JSONDatabase.__new__(JSONDatabase)
            Database.__init__(db)
            db.path = path
            async with db.transaction() as tx: await tx.set('x', 1)
            with patch('imccdb.core.os.replace', side_effect=OSError('disk error')):
                with self.assertRaises(PersistenceError): await db.close()
            self.assertEqual(path.read_text(), 'previous')
            self.assertEqual(sorted(p.name for p in Path(d).iterdir()), ['state.json'])

    async def test_commit_exception_context_no_duplicate_commit(self):
        db = Database()
        async with db.transaction() as tx:
            await tx.set('x', 1)
            await tx.commit()
        self.assertEqual(db.current_commit_id, 1)


if __name__ == '__main__': unittest.main()

class RollbackMutationTests(unittest.IsolatedAsyncioTestCase):
    async def test_rollback_discards_staged_writes(self):
        db = Database()
        tx = db.transaction()
        await tx.set('secret', {'mutable': [1]})
        await tx.rollback()
        self.assertEqual(tx.write_set, {})
        self.assertEqual(db.snapshot_at().as_dict(), {})

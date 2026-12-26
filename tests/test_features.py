import tempfile
import unittest
from pathlib import Path
from imccdb import Database, JSONDatabase, MISSING, SerializationError, HistoryUnavailableError

class FeatureTests(unittest.IsolatedAsyncioTestCase):
    async def test_snapshots_diff_and_cas(self):
        db = Database()
        async with db.transaction() as tx:
            self.assertTrue(await tx.compare_and_set('x', None, {'v':1}, missing=True))
        async with db.transaction() as tx:
            self.assertTrue(await tx.compare_and_set('x', {'v':1}, {'v':2}))
            await tx.set('y', None)
        a = db.snapshot_at(1)
        b = db.snapshot_at(2)
        self.assertEqual(a.get('x'), {'v':1})
        self.assertEqual(b.get('x'), {'v':2})
        self.assertEqual(len(db.diff(1,2)), 2)
        self.assertEqual(len(db.key_history('x')), 2)
        with self.assertRaises(TypeError): b.data['x'] = 1
        db.collect_garbage()
        with self.assertRaises(HistoryUnavailableError): db.snapshot_at(1)

    async def test_conflict_and_json(self):
        db = Database()
        a,b = db.transaction(),db.transaction()
        await a.set('x',1); await b.set('x',2)
        await a.commit()
        with self.assertRaises(SerializationError): await b.commit()
        with tempfile.TemporaryDirectory() as d:
            path = Path(d)/'state.json'
            store = JSONDatabase(path)
            async with store.transaction() as tx:
                await tx.set(('user',1), {'name':'Ada'})
            await store.close()
            restored = JSONDatabase(path)
            self.assertEqual(restored.snapshot_at().get(('user',1)), {'name':'Ada'})
            await restored.close()

if __name__ == '__main__': unittest.main()

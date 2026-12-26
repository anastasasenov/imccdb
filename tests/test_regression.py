"""Regression suite for imccdb 0.2.0. Run: python -m unittest discover -s tests -v"""
import asyncio
import json
import random
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from imccdb import (Database, JSONDatabase, IsolationLevel, TransactionState,
                    TransactionStateError, SerializationError, DatabaseClosedError,
                    HistoryUnavailableError, PersistenceError)


class RegressionTests(unittest.IsolatedAsyncioTestCase):
    async def test_isolation_snapshot_and_read_committed(self):
        for level in IsolationLevel:
            with self.subTest(level=level):
                db = Database()
                old = db.transaction(level)
                await old.get('x', 'absent')
                async with db.transaction() as writer:
                    await writer.set('x', None)
                    await writer.set('y', 2)
                self.assertEqual(await old.get('x', 'absent'), 'absent')
                self.assertEqual(await old.get('y', 'absent'), 2 if level == IsolationLevel.READ_COMMITTED else 'absent')
                await old.rollback()

    async def test_local_writes_deletes_and_none(self):
        db = Database()
        tx = db.transaction()
        await tx.set('x', None)
        self.assertIsNone(await tx.get('x', 'missing'))
        await tx.delete('x')
        self.assertEqual(await tx.get('x', 'missing'), 'missing')
        await tx.set('x', [1])
        self.assertEqual(await tx.get('x'), [1])
        await tx.commit()
        self.assertEqual(db.snapshot_at().get('x'), [1])
        for operation in (lambda: tx.get('x'), lambda: tx.set('x', 2), lambda: tx.delete('x'), tx.commit, tx.rollback):
            with self.assertRaises(TransactionStateError): await operation()

    async def test_invalid_keys_and_isolation(self):
        db = Database()
        with self.assertRaises(ValueError): db.transaction('invalid')
        tx = db.transaction()
        for operation in (lambda: tx.get(None), lambda: tx.set(None, 1), lambda: tx.delete(None)):
            with self.assertRaises(ValueError): await operation()
        with self.assertRaises(TypeError): await tx.get([])
        await tx.rollback()

    async def test_conflicts_and_atomic_multi_key_commit(self):
        db = Database()
        first, second = db.transaction(), db.transaction()
        await first.set('a', 1)
        await first.set('b', 1)
        await second.set('a', 2)
        await second.set('c', 2)
        await first.commit()
        with self.assertRaises(SerializationError): await second.commit()
        self.assertEqual(second.state, TransactionState.ABORTED)
        self.assertEqual(db.snapshot_at().as_dict(), {'a': 1, 'b': 1})
        self.assertEqual(db.current_commit_id, 1)

    async def test_write_skew_is_rejected(self):
        db = Database()
        async with db.transaction() as tx:
            await tx.set('a', 1)
            await tx.set('b', 1)
        x, y = db.transaction(), db.transaction()
        self.assertEqual(await x.get('b'), 1)
        self.assertEqual(await y.get('a'), 1)
        await x.set('a', 0)
        await y.set('b', 0)
        await x.commit()
        with self.assertRaises(SerializationError): await y.commit()

    async def test_rollback_context_and_cancellation(self):
        db = Database()
        tx = db.transaction()
        await tx.set('x', 3)
        await tx.rollback()
        self.assertEqual(db.snapshot_at().as_dict(), {})
        with self.assertRaisesRegex(RuntimeError, 'boom'):
            async with db.transaction() as t:
                await t.set('x', 4)
                raise RuntimeError('boom')
        entered = asyncio.Event()
        async def worker():
            async with db.transaction() as t:
                await t.set('x', 5)
                entered.set()
                await asyncio.sleep(100)
        task = asyncio.create_task(worker())
        await entered.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError): await task
        self.assertEqual(db.snapshot_at().as_dict(), {})

    async def test_timeout_before_commit(self):
        db = Database()
        async def worker():
            async with db.transaction() as tx:
                await tx.set('x', 1)
                await asyncio.sleep(1)
        with self.assertRaises(TimeoutError):
            await asyncio.wait_for(worker(), 0.01)
        self.assertEqual(db.current_commit_id, 0)

    async def test_read_only_commit_and_close(self):
        db = Database()
        tx = db.transaction()
        self.assertEqual(await tx.commit(), 0)
        active = db.transaction()
        await active.set('x', 1)
        await db.close()
        self.assertEqual(active.state, TransactionState.ABORTED)
        await db.close()
        with self.assertRaises(DatabaseClosedError): db.transaction()
        with self.assertRaises(DatabaseClosedError): db.snapshot_at()

    async def test_history_diff_gc_and_detached_values(self):
        db = Database()
        source = {'nested': [1]}
        async with db.transaction() as tx: await tx.set('x', source)
        source['nested'].append(2)
        old = db.transaction(IsolationLevel.SNAPSHOT)
        async with db.transaction() as tx:
            await tx.set('x', {'nested': [3]})
            await tx.set('y', None)
        snap = db.snapshot_at(1)
        self.assertEqual(snap.get('x'), {'nested': [1]})
        value = snap.get('x'); value['nested'].append(100)
        self.assertEqual(snap.get('x'), {'nested': [1]})
        self.assertEqual(len(db.diff(1, 2)), 2)
        self.assertEqual(len(db.key_history('x')), 2)
        self.assertEqual(db.collect_garbage(), 0)
        await old.rollback()
        self.assertGreaterEqual(db.collect_garbage(), 1)
        with self.assertRaises(HistoryUnavailableError): db.snapshot_at(1)
        with self.assertRaises(HistoryUnavailableError): db.snapshot_at(-1)
        with self.assertRaises(HistoryUnavailableError): db.snapshot_at(True)

    async def test_cas_and_delete_history(self):
        db = Database()
        async with db.transaction() as tx:
            self.assertFalse(await tx.compare_and_set('x', None, 1))
            self.assertTrue(await tx.compare_and_set('x', None, None, missing=True))
            self.assertTrue(await tx.compare_and_set('x', None, 2))
            self.assertFalse(await tx.compare_and_set('x', 5, 3))
        async with db.transaction() as tx: await tx.delete('x')
        self.assertEqual(db.snapshot_at().as_dict(), {})
        self.assertEqual(len(db.diff(1, 2)), 1)
        self.assertTrue(db.key_history('x')[-1].deleted)

    async def test_randomized_serial_commit_history(self):
        rng = random.Random(202615)
        db = Database()
        expected = {}
        for _ in range(180):
            key = rng.randrange(9)
            value = rng.randrange(10000)
            async with db.transaction() as tx:
                if rng.randrange(5) == 0:
                    await tx.delete(key)
                    expected.pop(key, None)
                else:
                    await tx.set(key, value)
                    expected[key] = value
            self.assertEqual(db.snapshot_at().as_dict(), expected)

    async def test_concurrent_counter_with_manual_retry(self):
        db = Database()
        conflicts = 0
        async def worker():
            nonlocal conflicts
            for _ in range(15):
                while True:
                    tx = db.transaction()
                    current = await tx.get('counter', 0)
                    await asyncio.sleep(0)
                    await tx.set('counter', current + 1)
                    try:
                        await tx.commit()
                        break
                    except SerializationError:
                        conflicts += 1
                        await asyncio.sleep(0)
        await asyncio.gather(*(worker() for _ in range(12)))
        self.assertEqual(db.snapshot_at().get('counter'), 180)
        self.assertGreater(conflicts, 0)

    async def test_json_round_trip_and_shutdown_only(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / 'checkpoint.json'
            db = JSONDatabase(path)
            async with db.transaction() as tx:
                for key in ('s', 7, False, 2.5, ('nested', 1)):
                    await tx.set(key, {'value': [None, True, 4]})
            self.assertFalse(path.exists())
            pending = db.transaction()
            await pending.set('uncommitted', 10)
            await db.close()
            self.assertEqual(pending.state, TransactionState.ABORTED)
            self.assertTrue(path.exists())
            restored = JSONDatabase(path)
            self.assertEqual(restored.current_commit_id, 1)
            self.assertEqual(len(restored.snapshot_at().as_dict()), 5)
            self.assertNotIn('uncommitted', restored.snapshot_at().as_dict())
            await restored.close()

    async def test_json_invalid_checkpoints(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / 'bad.json'
            for payload in ('{bad', '{}', '{"format":"imccdb-json-v1","commit_id":true,"entries":[]}',
                            json.dumps({'format':'imccdb-json-v1','commit_id':1,'entries':[
                                {'key':{'type':'str','value':'a'},'value':1},
                                {'key':{'type':'str','value':'a'},'value':2}]})):
                path.write_text(payload)
                with self.assertRaises(PersistenceError): JSONDatabase(path)

    async def test_json_unsupported_values_and_keys(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / 'data.json'
            db = JSONDatabase(path)
            async with db.transaction() as tx: await tx.set('object', {1, 2})
            with self.assertRaises(PersistenceError): await db.close()
            self.assertFalse(path.exists())
            db = JSONDatabase(path)
            async with db.transaction() as tx: await tx.set(frozenset({1}), 'x')
            with self.assertRaises(PersistenceError): await db.close()


if __name__ == '__main__':
    unittest.main()

"""Run: python -m coverage run --branch -m unittest -v tests
"""
import asyncio
import unittest
import random
import os
import time
import statistics
from imccdb import (Database, IsolationLevel as I, TransactionState as S,
                  TransactionStateError, DatabaseClosedError,
                  SerializationError, MISSING)


class MVCCTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.db = Database()

    async def test_basics_and_missing(self):
        self.assertIsNotNone(MISSING)
        self.assertEqual(self.db.current_commit_id, 0)
        self.assertFalse(self.db.closed)
        tx = self.db.transaction()
        self.assertEqual(await tx.get('a'), None)
        self.assertIs(await tx.get('a', MISSING), MISSING)  # first read caches absence
        await tx.set('a', None)
        self.assertIsNone(await tx.get('a', MISSING))
        await tx.set('b', {'x': [1]})
        value = await tx.get('b')
        value['x'].append(2)
        self.assertEqual(await tx.get('b'), {'x': [1]})
        await tx.delete('a')
        self.assertIs(await tx.get('a', MISSING), MISSING)
        self.assertEqual(await tx.commit(), 1)
        self.assertEqual(tx.state, S.COMMITTED)
        reader = self.db.transaction()
        self.assertIs(await reader.get('a', MISSING), MISSING)
        self.assertEqual(await reader.get('b'), {'x': [1]})
        await reader.commit()
        self.assertEqual(self.db.current_commit_id, 1)

    async def test_snapshots_and_read_committed(self):
        rc = self.db.transaction(I.READ_COMMITTED)
        rr = self.db.transaction(I.REPEATABLE_READ)
        snap = self.db.transaction(I.SNAPSHOT)
        serial = self.db.transaction(I.SERIALIZABLE)
        async with self.db.transaction() as writer:
            await writer.set('x', 7)
            await writer.set('y', 8)
        self.assertEqual(await rc.get('x'), 7)
        self.assertIsNone(await rr.get('x'))
        self.assertIsNone(await snap.get('x'))
        self.assertIsNone(await serial.get('x'))
        async with self.db.transaction() as writer:
            await writer.set('x', 9)
            await writer.delete('y')
        self.assertEqual(await rc.get('x'), 7)
        self.assertIs(await rc.get('y', MISSING), MISSING)
        self.assertIsNone(await rr.get('y'))
        for tx in (rc, rr, snap, serial):
            await tx.commit()

    async def test_conflicts_write_skew_and_manual_retry(self):
        a = self.db.transaction()
        b = self.db.transaction()
        await a.set('x', 1)
        await b.set('x', 2)
        await a.commit()
        with self.assertRaises(SerializationError):
            await b.commit()
        self.assertEqual(b.state, S.ABORTED)
        with self.assertRaises(TransactionStateError):
            await b.commit()
        c = self.db.transaction()
        await c.set('x', 2)
        await c.commit()
        p = self.db.transaction()
        q = self.db.transaction()
        await p.get('x')
        await q.get('x')
        await p.set('left', 1)
        await q.set('right', 1)
        await p.commit()
        # Both read x, but neither changes x; serial order is valid.
        await q.commit()
        r = self.db.transaction()
        s = self.db.transaction()
        await r.get('left')
        await s.get('right')
        await r.set('right', 3)
        await s.set('left', 3)
        await r.commit()
        with self.assertRaises(SerializationError):
            await s.commit()

    async def test_states_and_rollback(self):
        tx = self.db.transaction()
        await tx.set('x', 1)
        await tx.rollback()
        self.assertEqual(tx.state, S.ABORTED)
        for operation in (lambda: tx.get('x'), lambda: tx.set('x', 1),
                          lambda: tx.delete('x'), tx.rollback, tx.commit,
                          tx.__aenter__):
            with self.assertRaises(TransactionStateError):
                await operation()
        committed = self.db.transaction()
        await committed.commit()
        with self.assertRaises(TransactionStateError):
            await committed.commit()
        with self.assertRaises(TransactionStateError):
            await committed.rollback()

    async def test_close(self):
        tx = self.db.transaction()
        await tx.set('a', 1)
        await self.db.close()
        await self.db.close()
        self.assertTrue(self.db.closed)
        self.assertEqual(tx.state, S.ABORTED)
        with self.assertRaises(DatabaseClosedError):
            self.db.transaction()
        with self.assertRaises(TransactionStateError):
            await tx.get('a')
        self.assertEqual(self.db.current_commit_id, 0)

    async def test_gc_and_pinned_reads(self):
        async with self.db.transaction() as t:
            await t.set('x', 1)
        old = self.db.transaction(I.REPEATABLE_READ)
        rc = self.db.transaction(I.READ_COMMITTED)
        self.assertEqual(await rc.get('x'), 1)
        for n in (2, 3, 4):
            async with self.db.transaction() as t:
                await t.set('x', n)
        self.assertEqual(self.db.collect_garbage(), 0)
        self.assertEqual(await old.get('x'), 1)
        self.assertEqual(await rc.get('x'), 1)
        await old.rollback()
        await rc.rollback()
        self.assertEqual(self.db.collect_garbage(), 3)
        self.assertEqual(self.db.collect_garbage(), 0)
        self.assertEqual(len(self.db._history['x']), 1)

    async def test_cancellation_before_commit(self):
        tx = self.db.transaction()
        async def work():
            try:
                await tx.set('x', 1)
                await asyncio.sleep(10)
                await tx.commit()
            except asyncio.CancelledError:
                await tx.rollback()
                raise
        task = asyncio.create_task(work())
        await asyncio.sleep(0)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(tx.state, S.ABORTED)
        self.assertEqual(self.db.current_commit_id, 0)

    async def test_stress_contended_counter_with_manual_retries(self):
        workers, increments = 24, 30
        attempts = 0
        conflicts = 0
        async with self.db.transaction() as tx:
            await tx.set('counter', 0)

        async def worker():
            nonlocal attempts, conflicts
            for _ in range(increments):
                while True:
                    tx = self.db.transaction()
                    current = await tx.get('counter')
                    await asyncio.sleep(0)  # force overlapping snapshots
                    await tx.set('counter', current + 1)
                    attempts += 1
                    try:
                        await tx.commit()
                        break
                    except SerializationError:
                        conflicts += 1
                        await asyncio.sleep(0)

        await asyncio.wait_for(asyncio.gather(*(worker() for _ in range(workers))), 20)
        async with self.db.transaction() as tx:
            self.assertEqual(await tx.get('counter'), workers * increments)
        self.assertEqual(self.db.current_commit_id, workers * increments + 1)
        self.assertGreater(conflicts, 0)
        self.assertEqual(attempts, workers * increments + conflicts)
        self.assertFalse(self.db._active)

    async def test_stress_atomic_multi_key_publication(self):
        async with self.db.transaction() as tx:
            await tx.set('a', 0)
            await tx.set('b', 0)
        observed = []
        async def writer():
            for n in range(1, 150):
                async with self.db.transaction() as tx:
                    await tx.set('a', n)
                    await tx.set('b', n)
                await asyncio.sleep(0)

        async def reader():
            for _ in range(180):
                async with self.db.transaction(I.SNAPSHOT) as tx:
                    a = await tx.get('a')
                    await asyncio.sleep(0)
                    b = await tx.get('b')
                    observed.append((a, b))
                await asyncio.sleep(0)

        await asyncio.wait_for(asyncio.gather(writer(), *(reader() for _ in range(8))), 10)
        self.assertTrue(observed)
        self.assertTrue(all(a == b for a, b in observed))

    async def test_stress_disjoint_writers(self):
        start = asyncio.Event()
        async def worker(n):
            tx = self.db.transaction()
            await tx.set(('key', n), n)
            await start.wait()
            return await tx.commit()

        tasks = [asyncio.create_task(worker(n)) for n in range(250)]
        await asyncio.sleep(0)
        start.set()
        ids = await asyncio.wait_for(asyncio.gather(*tasks), 10)
        self.assertEqual(sorted(ids), list(range(1, 251)))
        self.assertEqual(self.db.current_commit_id, 250)
        async with self.db.transaction() as tx:
            for n in range(250):
                self.assertEqual(await tx.get(('key', n)), n)

    async def test_stress_write_skew_prevention(self):
        for iteration in range(80):
            a = self.db.transaction(I.SERIALIZABLE)
            b = self.db.transaction(I.SERIALIZABLE)
            left = ('left', iteration)
            right = ('right', iteration)
            self.assertIsNone(await a.get(right))
            self.assertIsNone(await b.get(left))
            await a.set(left, True)
            await b.set(right, True)
            results = await asyncio.gather(a.commit(), b.commit(), return_exceptions=True)
            self.assertEqual(sum(isinstance(x, SerializationError) for x in results), 1)
            self.assertEqual(sum(isinstance(x, int) for x in results), 1)
            self.assertEqual({a.state, b.state}, {S.COMMITTED, S.ABORTED})

    async def test_stress_gc_with_long_lived_snapshots(self):
        async with self.db.transaction() as tx:
            await tx.set('v', 0)
        snapshots = [self.db.transaction(I.SNAPSHOT) for _ in range(16)]
        async def writer():
            for n in range(1, 120):
                async with self.db.transaction() as tx:
                    await tx.set('v', n)
                self.db.collect_garbage()
                await asyncio.sleep(0)
        async def reader(tx):
            for _ in range(25):
                self.assertEqual(await tx.get('v'), 0)
                await asyncio.sleep(0)
            await tx.rollback()
        await asyncio.wait_for(asyncio.gather(writer(), *(reader(tx) for tx in snapshots)), 10)
        self.assertGreaterEqual(self.db.collect_garbage(), 0)
        self.assertEqual(len(self.db._history['v']), 1)

    async def test_randomized_history_serializability(self):
        """Seeded concurrent history, checked against commit-order replay."""
        seed = 731992
        rng = random.Random(seed)
        plans = []
        for _ in range(180):
            key = rng.randrange(8)
            delta = rng.randint(1, 5)
            delay = rng.randrange(4)
            plans.append((key, delta, delay))
        history = []

        async def execute(key, delta, delay):
            tx = self.db.transaction(I.SERIALIZABLE)
            before = await tx.get(key, 0)
            for _ in range(delay):
                await asyncio.sleep(0)
            await tx.set(key, before + delta)
            try:
                commit_id = await tx.commit()
                history.append((commit_id, key, before, delta))
            except SerializationError:
                self.assertEqual(tx.state, S.ABORTED)

        await asyncio.wait_for(asyncio.gather(
            *(execute(*plan) for plan in plans)), 15)
        self.assertTrue(history)
        model = {}
        for commit_id, key, before, delta in sorted(history):
            self.assertEqual(before, model.get(key, 0),
                             f'seed={seed} commit={commit_id}')
            model[key] = before + delta
        self.assertEqual([h[0] for h in sorted(history)],
                         list(range(1, len(history) + 1)))
        async with self.db.transaction() as tx:
            for key in range(8):
                self.assertEqual(await tx.get(key, 0), model.get(key, 0))

    async def test_randomized_transfer_history_invariant(self):
        seed = 99831
        rng = random.Random(seed)
        accounts = 12
        initial = 100
        async with self.db.transaction() as tx:
            for i in range(accounts):
                await tx.set(i, initial)
        plans = [(rng.randrange(accounts), rng.randrange(accounts),
                  rng.randrange(1, 15)) for _ in range(200)]
        successes = []

        async def transfer(src, dst, amount):
            if src == dst:
                return
            tx = self.db.transaction()
            src_value = await tx.get(src)
            dst_value = await tx.get(dst)
            await asyncio.sleep(0)
            if src_value >= amount:
                await tx.set(src, src_value - amount)
                await tx.set(dst, dst_value + amount)
            try:
                await tx.commit()
                if src_value >= amount:
                    successes.append((src, dst, amount))
            except SerializationError:
                pass

        await asyncio.wait_for(asyncio.gather(
            *(transfer(*plan) for plan in plans)), 15)
        async with self.db.transaction() as tx:
            balances = [await tx.get(i) for i in range(accounts)]
        self.assertEqual(sum(balances), accounts * initial)
        self.assertTrue(all(x >= 0 for x in balances))
        self.assertTrue(successes)

    async def test_cancellation_in_context_rolls_back(self):
        started = asyncio.Event()
        holder = []

        async def operation():
            async with self.db.transaction() as tx:
                holder.append(tx)
                await tx.set('cancelled', 42)
                started.set()
                await asyncio.sleep(3600)

        task = asyncio.create_task(operation())
        await started.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(holder[0].state, S.ABORTED)
        async with self.db.transaction() as tx:
            self.assertIsNone(await tx.get('cancelled'))

    async def test_timeout_in_context_rolls_back(self):
        holder = []

        async def operation():
            async with self.db.transaction() as tx:
                holder.append(tx)
                await tx.set('timeout', 'never committed')
                await asyncio.sleep(3600)

        with self.assertRaises(TimeoutError):
            await asyncio.wait_for(operation(), timeout=0.01)
        self.assertEqual(holder[0].state, S.ABORTED)
        self.assertEqual(self.db.current_commit_id, 0)
        self.assertFalse(self.db._active)

    async def test_timeout_after_commit_does_not_undo_commit(self):
        committed = asyncio.Event()
        holder = []

        async def operation():
            async with self.db.transaction() as tx:
                holder.append(tx)
                await tx.set('durable_in_memory', 99)
                await tx.commit()
                committed.set()
                await asyncio.sleep(3600)

        task = asyncio.create_task(operation())
        await committed.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(holder[0].state, S.COMMITTED)
        async with self.db.transaction() as tx:
            self.assertEqual(await tx.get('durable_in_memory'), 99)

    async def test_timeout_while_waiting_before_commit(self):
        gate = asyncio.Event()
        holder = []

        async def operation():
            async with self.db.transaction() as tx:
                holder.append(tx)
                await tx.set('gated', 1)
                await gate.wait()
                await tx.commit()

        with self.assertRaises(TimeoutError):
            await asyncio.wait_for(operation(), timeout=0.01)
        gate.set()
        self.assertEqual(holder[0].state, S.ABORTED)
        self.assertEqual(self.db.current_commit_id, 0)

    @unittest.skipUnless(os.getenv('MVCC_BENCH') == '1',
                         'opt-in: MVCC_BENCH=1')
    async def test_benchmark_sequential_and_contended(self):
        """Informational timings, not performance assertions."""
        n = 2000
        samples = []
        start = time.perf_counter()
        for i in range(n):
            async with self.db.transaction() as tx:
                await tx.set(i, i)
        elapsed = time.perf_counter() - start
        samples.append(('sequential writes/s', n / elapsed))
        start = time.perf_counter()
        for i in range(n):
            async with self.db.transaction() as tx:
                self.assertEqual(await tx.get(i), i)
        elapsed = time.perf_counter() - start
        samples.append(('snapshot reads/s', n / elapsed))

        async def contended(worker):
            conflicts = 0
            for _ in range(30):
                while True:
                    tx = self.db.transaction()
                    value = await tx.get('hot', 0)
                    await asyncio.sleep(0)
                    await tx.set('hot', value + 1)
                    try:
                        await tx.commit()
                        break
                    except SerializationError:
                        conflicts += 1
            return conflicts

        start = time.perf_counter()
        conflicts = await asyncio.gather(*(contended(i) for i in range(12)))
        elapsed = time.perf_counter() - start
        samples.append(('contended commits/s', 360 / elapsed))
        print('\nMVCC benchmark (single event loop):')
        for name, rate in samples:
            print(f'  {name}: {rate:,.0f}')
        print(f'  conflicts: {sum(conflicts)}')
        self.assertEqual(self.db.current_commit_id, n + 360)

    @unittest.skipUnless(os.getenv('MVCC_BENCH') == '1',
                         'opt-in: MVCC_BENCH=1')
    async def test_benchmark_high_contention_matrix(self):
        """Compare hot-key contention at increasing worker counts.

        Each worker performs 20 successful increments with manual retries.
        An asyncio yield after reading deliberately maximizes overlap.
        """
        rows = []
        for workers in (12, 24, 48, 96):
            db = Database()
            operations_per_worker = 20
            attempts = 0
            conflicts = 0

            async def worker():
                nonlocal attempts, conflicts
                for _ in range(operations_per_worker):
                    while True:
                        tx = db.transaction()
                        before = await tx.get('hot', 0)
                        await asyncio.sleep(0)
                        await tx.set('hot', before + 1)
                        attempts += 1
                        try:
                            await tx.commit()
                            break
                        except SerializationError:
                            conflicts += 1

            start = time.perf_counter()
            await asyncio.wait_for(asyncio.gather(
                *(worker() for _ in range(workers))), 60)
            elapsed = time.perf_counter() - start
            successes = workers * operations_per_worker
            async with db.transaction() as tx:
                self.assertEqual(await tx.get('hot'), successes)
            self.assertEqual(db.current_commit_id, successes)
            self.assertEqual(attempts, successes + conflicts)
            rows.append((workers, successes, conflicts, elapsed,
                         successes / elapsed, conflicts / attempts))
        print('\nHigh-contention hot-key benchmark (single event loop):')
        print(' workers  commits  conflicts   seconds  commits/s  abort%')
        for workers, successes, conflicts, elapsed, rate, abort_fraction in rows:
            print(f'{workers:8d} {successes:8d} {conflicts:10d} '
                  f'{elapsed:9.3f} {rate:10.0f} {abort_fraction * 100:7.1f}')


if __name__ == '__main__':
    unittest.main()

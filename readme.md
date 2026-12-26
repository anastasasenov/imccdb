
## imccdb: Async MVCC database with Python 3.15 frozendict snapshots

[![License: MIT](https://shields.io)](https://opensource.org)
[![AI Assisted](https://shields.io)]()

Experimental, standard-library-only async MVCC ( Multi-Version Concurrency Control ) key/value store for Python 3.15. It is in-memory transactional database with snapshot-based isolation, serializable conflict validation, atomic commits, and explicit transaction lifecycle management.


### Features

* Python 3.15 built-in frozendict for immutable published roots and detached snapshot mappings; MappingProxyType fallback on earlier interpreters. This is not structural sharing: commits still copy the full root.
* Historical db.snapshot_at(commit_id) with detached values, db.diff(a, b) to inspect changes, and db.key_history(key) for retained versions.
* await tx.compare_and_set(key, expected, replacement, missing=False) stages a conditional write. Commit still validates concurrency; handle `SerializationError`.
* Four isolation levels (READ_COMMITTED, REPEATABLE_READ, SNAPSHOT, SERIALIZABLE) with conservative OCC for writers.
* JSONDatabase(path) loads JSON at initialization and saves only on orderly await db.close(). No WAL or crash recovery.
* No third-party runtime dependencies.
* Atomic, all-or-nothing commits
  READ_COMMITTED isolation
  REPEATABLE_READ isolation
  SNAPSHOT as an official synonym for REPEATABLE_READ
  SERIALIZABLE conflict validation
* Manual retry handling
* Automatic rollback on exceptions
* Cancellation support before commit begins
* Database shutdown that aborts active transactions
* Default values supported by `get()`


### Transactions

A transaction provides an isolated view of the database and collects local changes until commit.

A transaction can be in one of the following states:

```text
ACTIVE
COMMITTING
COMMITTED
ABORTED
```

The normal lifecycle is:

    ACTIVE -> COMMITTING -> COMMITTED

A failed or cancelled transaction follows:

    ACTIVE -> ABORTED

Once a transaction is COMMITTED or ABORTED, it cannot be reused.


### Examples

Install module:

    $ pip install git+https://github.com/xxx/imccdb.git

Version/Snapshot example:

```python
import asyncio
from imccdb import Database

async def main():
    db = Database()
    async with db.transaction() as tx:
        await tx.compare_and_set('count', None, 1, missing=True)
    async with db.transaction() as tx:
        await tx.compare_and_set('count', 1, 2)
    print(db.snapshot_at(1).get('count'))  # 1
    print(db.snapshot_at().get('count'))   # 2
    print(db.diff(1, 2))
    await db.close()

asyncio.run(main())
```

Persistence example:

```python
import asyncio
from imccdb import JSONDatabase, IsolationLevel
 
async def main():
    db = JSONDatabase("database.json")
 
    async with db.transaction(IsolationLevel.SERIALIZABLE) as tx:
        await tx.set("username", "Alice")
        await tx.set("balance", 1500)
 
    await db.close()
 
asyncio.run(main())
```

Restore example

```python
import asyncio
from mvcc_json import JSONDatabase
 
async def main():
    db = JSONDatabase("database.json")
 
    async with db.transaction() as tx:
        await tx.set("username", "Alice")
        await tx.set("balance", 1500)
        await tx.set("settings", {
            "theme": "dark",
            "notifications": True
        })
 
    # Save committed data to JSON during shutdown.
    await db.close()
 
    # Load the previously saved database.
    restored = JSONDatabase("database.json")
 
    async with restored.transaction() as tx:
        print(await tx.get("username"))
        print(await tx.get("balance"))
 
    await restored.close()
 
asyncio.run(main())
```


### Limitations

* Single event-loop thread only; no multi-process safety, secondary indexes, predicate validation, or automatic retries. 
* Snapshots are detached copies and nested values can be mutable; use Snapshot.get() for defensive copies. 
* Garbage collection discards historical visibility. 
* JSON supports JSON-native values and tagged string/int/bool/finite-float/tuple keys; it preserves only latest live keys and the commit ID.


### Tests

Run tests: 

    $ python -m unittest discover -s tests -v
    $ MVCC_BENCH=1 python -m unittest discover -s tests -v # plus benchmark tests

Run coverage report:

    $ pip install coverage
    $ python -m coverage run --branch --source=imccdb -m unittest discover -s tests
    $ python -m coverage report -m

Run mutation tests:

    $ python tools/mutation_test.py

The runner creates a fresh temporary copy of the package and tests for each of 16 deliberately selected source-code mutations.
It executes the full test suite against each mutated copy. The JSON report is written to MUTATION_RESULTS.json.


### Inspire By

MVCC-Database ( https://github.com/gs-verified/MVCC-Database )



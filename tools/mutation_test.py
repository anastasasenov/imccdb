"""Deterministic mutation smoke suite; no third-party dependencies.

Run from project root: python tools/mutation_test.py
Each mutation executes the unmodified tests against an isolated modified copy.
"""
from __future__ import annotations
import json
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MUTATIONS = [
    ('snapshot_future_visibility', 'if version.commit_id <= target:', 'if version.commit_id >= target:'),
    ('snapshot_bounds', 'self._history_floor <= target <= self._id', 'self._history_floor <= target < self._id'),
    ('snapshot_tombstones', 'if version is not None and not version.deleted:', 'if version is not None and version.deleted:'),
    ('read_committed_visibility',
     'if self.isolation is IsolationLevel.READ_COMMITTED\n                else',
     'if self.isolation is not IsolationLevel.READ_COMMITTED\n                else'),
    ('local_delete_read', 'default if value is _DELETE else', 'default if value is not _DELETE else'),
    ('commit_conflict_detection', 'latest.commit_id > self.start_commit_id', 'latest.commit_id < self.start_commit_id'),
    ('commit_id_increment', 'commit_id = self.db._id + 1', 'commit_id = self.db._id + 2'),
    ('cas_equality', 'actual == expected', 'actual != expected'),
    ('read_only_commit_state', 'self.state = TransactionState.COMMITTED', 'self.state = TransactionState.ABORTED'),
    ('rollback_discard',
     'TransactionState.ABORTED\n            self.write_set.clear()\n            self.db._active.discard(self)',
     'TransactionState.ABORTED\n            self.write_set.clear()\n            pass'),
    ('gc_floor', 'if version.commit_id <= floor:', 'if version.commit_id < floor:'),
    ('checkpoint_format', 'data["format"] != "imccdb-json-v1"', 'data["format"] == "imccdb-json-v1"'),
    ('checkpoint_duplicate_key', 'if key in root:', 'if key not in root:'),
    ('checkpoint_zero_id', 'if root and commit_id == 0:', 'if root and commit_id != 0:'),
    ('key_none_validation', 'if key is None:', 'if key is not None:'),
    ('snapshot_diff', 'and before[key] == after[key]', 'and before[key] != after[key]'),
]


def run_tests(workspace):
    return subprocess.run(
        [sys.executable, '-m', 'unittest', 'discover', '-s', 'tests', '-q'],
        cwd=workspace, text=True, capture_output=True, timeout=20)


def copy_project(workspace):
    for folder in ('imccdb', 'tests'):
        shutil.copytree(ROOT / folder, workspace / folder,
                        ignore=shutil.ignore_patterns('__pycache__'))


def main():
    source = (ROOT / 'imccdb/core.py').read_text(encoding='utf-8')

    # Report every stale mutation at once, not only the first.
    stale = [f'{name}: found {source.count(before)}'
             for name, before, _ in MUTATIONS if source.count(before) != 1]
    if stale:
        raise RuntimeError('expected exactly one mutation site each:\n' + '\n'.join(stale))

    # If the unmodified tests fail, every mutant would look "killed".
    with tempfile.TemporaryDirectory(prefix='imccdb-baseline-') as tmp:
        copy_project(Path(tmp))
        baseline = run_tests(Path(tmp))
        if baseline.returncode:
            raise RuntimeError('baseline tests fail:\n' + baseline.stdout + baseline.stderr)

    results = []
    for name, before, after in MUTATIONS:
        with tempfile.TemporaryDirectory(prefix='imccdb-mutant-') as tmp:
            workspace = Path(tmp)
            copy_project(workspace)
            (workspace / 'imccdb/core.py').write_text(
                source.replace(before, after, 1), encoding='utf-8')
            try:
                proc = run_tests(workspace)
                status = 'killed' if proc.returncode else 'survived'
                detail = '\n'.join((proc.stdout + proc.stderr).splitlines()[-5:])
            except subprocess.TimeoutExpired:
                status, detail = 'timeout', 'Mutant exceeded 20 seconds'
        results.append({'mutant': name, 'status': status, 'detail': detail})
        print(f'{name}: {status}', flush=True)

    killed = sum(r['status'] == 'killed' for r in results)
    print(f'\nMutation score: {killed}/{len(results)} ({killed/len(results):.1%}); timeouts excluded from kills')
    report = {'killed': killed, 'total': len(results), 'score': killed / len(results), 'results': results}
    (ROOT / 'MUTATION_RESULTS.json').write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')
    return 0 if killed == len(results) else 1


if __name__ == '__main__':
    sys.exit(main())




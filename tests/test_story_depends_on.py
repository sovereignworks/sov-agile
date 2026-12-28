"""Tests for nullable story depends_on, transitive cycle check, cross-sprint depends_on_open, and PG17."""
from __future__ import annotations

import inspect
import os
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor

from sov_agile import store as store_mod
from sov_agile.server import _validate_args, tool_catalog
from sov_agile.store import AgileStore


class _StubStore(AgileStore):
    def __init__(self, valid_ids: dict[str, str], graph: dict[str, list[str]] | None = None, statuses: dict[str, str] | None = None) -> None:
        self._lock = threading.RLock()
        self._valid = valid_ids
        self._graph = dict(graph or {})
        self._statuses = dict(statuses or {})

    def _scope(self, table: str, identifier: str, program_code: str, vision_id=None):
        assert table == 'stories'
        if self._valid.get(identifier) != program_code:
            raise ValueError(f'story_out_of_scope:{identifier}')
        return {'id': identifier, 'program_code': program_code}

    def _load_program_depends_map(self, program_code: str) -> dict[str, list[str]]:
        return {k: list(v) for k, v in self._graph.items() if self._valid.get(k) == program_code}

    def _all(self, query, params=()):
        ids = list(params[0]) if params else []
        return [{'id': i, 'status': self._statuses.get(i, 'backlog')} for i in ids if i in self._statuses]


class TestStoryDependsOn(unittest.TestCase):
    def test_mcp_schema_and_arg_validation_include_depends_on(self) -> None:
        by_name = {t['name']: t for t in tool_catalog()}
        for op in ('create_story', 'update_story'):
            props = by_name[op]['inputSchema']['properties']
            self.assertIn('depends_on', props)
            self.assertEqual(props['depends_on']['items'], {'type': 'string'})
        with self.assertRaises(ValueError):
            _validate_args('update_story', {'story_id': 's1', 'depends_on': 's0'})
        with self.assertRaises(ValueError):
            _validate_args('update_story', {'story_id': 's1', 'depends_on': [123]})
        _validate_args('update_story', {'story_id': 's1', 'depends_on': ['s0', 's2']})

    def test_validate_depends_on_null_empty_self_cross_program_and_cycles(self) -> None:
        self.assertTrue(hasattr(store_mod, '_compute_depends_on_open'))
        compute_open = store_mod._compute_depends_on_open
        store = _StubStore(
            {'s0': 'PROG', 's1': 'PROG', 's2': 'PROG', 'other': 'OTHER'},
            graph={'s1': ['s0'], 's2': ['s1']},
            statuses={'s0': 'done', 's1': 'in_progress', 'ext': 'backlog'},
        )
        self.assertTrue(hasattr(store, '_validate_depends_on'))
        self.assertIsNone(store._validate_depends_on(None, 'PROG', self_id='s0'))
        self.assertEqual(store._validate_depends_on([], 'PROG', self_id='s0'), [])
        self.assertEqual(store._validate_depends_on(['s0', ' s0 '], 'PROG', self_id='s1'), ['s0'])
        with self.assertRaisesRegex(ValueError, 'invalid_depends_on_item'):
            store._validate_depends_on([''], 'PROG', self_id='s1')
        with self.assertRaisesRegex(ValueError, 'self_dependency_forbidden'):
            store._validate_depends_on(['s1'], 'PROG', self_id='s1')
        with self.assertRaisesRegex(ValueError, 'story_out_of_scope:other'):
            store._validate_depends_on(['other'], 'PROG', self_id='s1')
        # Transitive cycle: s2 -> s1 -> s0, adding s0 -> s2 must fail!
        with self.assertRaisesRegex(ValueError, 'dependency_cycle_forbidden'):
            store._validate_depends_on(['s2'], 'PROG', self_id='s0')
        # Cross-sprint depends_on_open marks only non-verified/non-done prerequisites!
        attached = compute_open([
            {'id': 'a', 'depends_on': None},
            {'id': 'b', 'depends_on': []},
            {'id': 'c', 'depends_on': ['s0', 's1', 'ext']},
        ], {'s0': 'done', 's1': 'in_progress', 'ext': 'backlog'})
        self.assertEqual([r['depends_on_open'] for r in attached], [[], [], ['s1', 'ext']])


@unittest.skipUnless(os.environ.get('SOV_AGILE_TEST_DSN'), 'requires PG17 DSN')
class TestStoryDependsOnPG17(unittest.TestCase):
    def test_pg17_null_vs_empty_preserve_cycle_and_cross_sprint_open(self) -> None:
        dsn = os.environ['SOV_AGILE_TEST_DSN']
        store = AgileStore(dsn)
        self.assertIn('depends_on', inspect.signature(store.create_story).parameters)
        prog = f'DEP_{os.getpid()}'
        store.upsert_program(prog, 'Dep Test')
        vis = store.create_vision(prog, 'V1', 'body')
        s0 = store.create_story(prog, vis['id'], 'S0', 'body')
        s1 = store.create_story(prog, vis['id'], 'S1', 'body', depends_on=[])
        s2 = store.create_story(prog, vis['id'], 'S2', 'body', depends_on=[s1['id']])
        self.assertIsNone(s0['depends_on'])
        self.assertEqual(s1['depends_on'], [])
        self.assertEqual(s2['depends_on'], [s1['id']])
        # Omitted update preserves NULL vs []!
        s0_u = store.update_story(s0['id'], title='S0b')
        s1_u = store.update_story(s1['id'], title='S1b')
        self.assertIsNone(s0_u['depends_on'])
        self.assertEqual(s1_u['depends_on'], [])
        # Transitive cycle s2 -> s1 -> s0 rejected when adding s0 -> s2!
        store.update_story(s1['id'], depends_on=[s0['id']])
        with self.assertRaisesRegex(ValueError, 'dependency_cycle_forbidden'):
            store.update_story(s0['id'], depends_on=[s2['id']])

    def test_pg17_concurrent_opposite_updates_no_deadlock_no_cycle(self) -> None:
        dsn = os.environ['SOV_AGILE_TEST_DSN']
        setup = AgileStore(dsn)
        self.assertIn('depends_on', inspect.signature(setup.create_story).parameters)
        prog = f'DEPRACE_{os.getpid()}'
        setup.upsert_program(prog, 'Dep Race Test')
        vis = setup.create_vision(prog, 'V1', 'body')
        a = setup.create_story(prog, vis['id'], 'A', 'body', depends_on=[])
        b = setup.create_story(prog, vis['id'], 'B', 'body', depends_on=[])
        barrier = threading.Barrier(2)

        def worker(target_id: str, other_id: str) -> int:
            st = AgileStore(dsn)
            barrier.wait(timeout=10)
            cycles = 0
            for i in range(20):
                deps = [other_id] if (i % 2 == 0) else []
                try:
                    st.update_story(target_id, depends_on=deps)
                except ValueError as exc:
                    self.assertEqual(str(exc), 'dependency_cycle_forbidden')
                    cycles += 1
            return cycles

        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(worker, a['id'], b['id'])
            f2 = pool.submit(worker, b['id'], a['id'])
            f1.result(timeout=30)
            f2.result(timeout=30)
        # Verify no cycle exists at the end (A -> B and B -> A cannot both hold).
        by_id = {row['id']: row for row in setup.query_backlog(program_code=prog)}
        final_a = by_id[a['id']]
        final_b = by_id[b['id']]
        self.assertFalse(
            (b['id'] in (final_a['depends_on'] or []))
            and (a['id'] in (final_b['depends_on'] or [])),
            f'cycle detected: A={final_a["depends_on"]} B={final_b["depends_on"]}',
        )


if __name__ == '__main__':
    unittest.main()

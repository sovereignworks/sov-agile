"""Tests for nullable story depends_on, transitive cycle check, cross-sprint depends_on_open, and PG17."""
from __future__ import annotations

import os
import threading
import unittest
from pathlib import Path

from sov_agile.server import _validate_args, tool_catalog
from sov_agile.store import AgileStore, _compute_depends_on_open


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
    def test_migration_defines_nullable_jsonb_array_column(self) -> None:
        mig = Path(__file__).resolve().parent.parent / 'migrations' / '0004_story_depends_on.sql'
        self.assertTrue(mig.is_file())
        sql_text = mig.read_text(encoding='utf-8')
        self.assertIn('ADD COLUMN IF NOT EXISTS depends_on JSONB DEFAULT NULL', sql_text)
        self.assertIn("depends_on IS NULL OR jsonb_typeof(depends_on) = 'array'", sql_text)
        self.assertNotIn('NOT NULL', sql_text)

    def test_mcp_schema_and_arg_validation_include_depends_on(self) -> None:
        by_name = {t['name']: t for t in tool_catalog()}
        for op in ('create_story', 'update_story'):
            prop = by_name[op]['inputSchema']['properties']['depends_on']
            self.assertEqual(prop['items'], {'type': 'string'})
        with self.assertRaises(ValueError):
            _validate_args('update_story', {'story_id': 's1', 'depends_on': 's0'})
        with self.assertRaises(ValueError):
            _validate_args('update_story', {'story_id': 's1', 'depends_on': [123]})
        _validate_args('update_story', {'story_id': 's1', 'depends_on': ['s0', 's2']})

    def test_validate_depends_on_null_empty_self_cross_program_and_cycles(self) -> None:
        store = _StubStore(
            {'s0': 'PROG', 's1': 'PROG', 's2': 'PROG', 'other': 'OTHER'},
            graph={'s1': ['s0'], 's2': ['s1']},
            statuses={'s0': 'done', 's1': 'in_progress', 'ext': 'backlog'},
        )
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
        attached = _compute_depends_on_open([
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


if __name__ == '__main__':
    unittest.main()

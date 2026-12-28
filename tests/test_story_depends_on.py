"""Tests for authoritative story depends_on column, validation, and MCP tool schema."""
from __future__ import annotations

import unittest
from pathlib import Path

from sov_agile.server import _validate_args, tool_catalog
from sov_agile.store import AgileStore


class _StubStore(AgileStore):
    def __init__(self, valid_ids: dict[str, str]) -> None:
        self._valid = valid_ids

    def _scope(self, table: str, identifier: str, program_code: str, vision_id=None):
        assert table == 'stories'
        if self._valid.get(identifier) != program_code:
            raise ValueError(f'story_out_of_scope:{identifier}')
        return {'id': identifier, 'program_code': program_code}


class TestStoryDependsOn(unittest.TestCase):
    def test_migration_defines_jsonb_array_column(self) -> None:
        mig = Path(__file__).resolve().parent.parent / 'migrations' / '0004_story_depends_on.sql'
        self.assertTrue(mig.is_file())
        sql_text = mig.read_text(encoding='utf-8')
        self.assertIn('ADD COLUMN IF NOT EXISTS depends_on JSONB', sql_text)
        self.assertIn("jsonb_typeof(depends_on) = 'array'", sql_text)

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

    def test_validate_depends_on_rejects_self_blank_and_cross_program(self) -> None:
        store = _StubStore({'s0': 'PROG', 's1': 'PROG', 'other': 'OTHER'})
        self.assertEqual(store._validate_depends_on(['s0', ' s0 '], 'PROG', self_id='s1'), ['s0'])
        with self.assertRaisesRegex(ValueError, 'invalid_depends_on_item'):
            store._validate_depends_on([''], 'PROG', self_id='s1')
        with self.assertRaisesRegex(ValueError, 'self_dependency_forbidden'):
            store._validate_depends_on(['s1'], 'PROG', self_id='s1')
        with self.assertRaisesRegex(ValueError, 'story_out_of_scope:other'):
            store._validate_depends_on(['other'], 'PROG', self_id='s1')


if __name__ == '__main__':
    unittest.main()

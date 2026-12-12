"""Tests enforcing at most one active sprint per program (migration + Store guard)."""
from __future__ import annotations

import os
import unittest
from pathlib import Path
from typing import Any

from sov_agile.store import AgileStore


class _FakeStore(AgileStore):
    """Minimal in-memory AgileStore harness exercising _transition_sprint directly."""

    def __init__(self, sprints: dict[str, dict[str, Any]]) -> None:
        self._sprints = {k: dict(v) for k, v in sprints.items()}

    def _get(self, table: str, identifier: str) -> dict[str, Any]:
        assert table == "sprints"
        if identifier not in self._sprints:
            raise KeyError(identifier)
        return self._sprints[identifier]

    def _one(self, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
        if sql.startswith("SELECT id FROM sprints WHERE program_code = %s AND status = 'active'"):
            prog, sid = params
            for row in self._sprints.values():
                if row["program_code"] == prog and row["status"] == "active" and row["id"] != sid:
                    return {"id": row["id"]}
            return None
        if sql.startswith("UPDATE sprints SET status = 'active'"):
            (sid,) = params
            self._sprints[sid]["status"] = "active"
            return dict(self._sprints[sid])
        if sql.startswith("UPDATE sprints SET status = 'closed'"):
            (sid,) = params
            self._sprints[sid]["status"] = "closed"
            return dict(self._sprints[sid])
        if sql.startswith("UPDATE sprints SET status = %s"):
            status, sid = params
            self._sprints[sid]["status"] = status
            return dict(self._sprints[sid])
        raise AssertionError(f"unexpected SQL: {sql}")


class SingleActiveSprintTests(unittest.TestCase):
    def test_migration_0002_declares_unique_partial_active_sprint_index(self) -> None:
        mig = Path(__file__).resolve().parents[1] / "migrations" / "0002_one_active_sprint_per_program.sql"
        self.assertTrue(mig.is_file(), "missing migration 0002_one_active_sprint_per_program.sql")
        sql = mig.read_text(encoding="utf-8")
        self.assertIn("CREATE UNIQUE INDEX", sql)
        self.assertIn("ON sprints (program_code)", sql)
        self.assertIn("WHERE status = 'active'", sql)

    def test_transition_sprint_blocks_second_active_sprint_same_program(self) -> None:
        store = _FakeStore(
            {
                "sp1": {"id": "sp1", "program_code": "CODEX", "status": "planned"},
                "sp2": {"id": "sp2", "program_code": "CODEX", "status": "planned"},
                "sp3": {"id": "sp3", "program_code": "CODEX", "status": "paused"},
                "sp_other": {"id": "sp_other", "program_code": "ATLAS", "status": "planned"},
            }
        )
        # First sprint activates cleanly
        res1 = store._transition_sprint("sp1", "planned", "active")
        self.assertEqual(res1["status"], "active")

        # Second sprint in SAME program is rejected on start AND on resume
        with self.assertRaisesRegex(ValueError, "program_already_has_active_sprint"):
            store._transition_sprint("sp2", "planned", "active")
        with self.assertRaisesRegex(ValueError, "program_already_has_active_sprint"):
            store._transition_sprint("sp3", "paused", "active")

        # Different program activates cleanly
        res_other = store._transition_sprint("sp_other", "planned", "active")
        self.assertEqual(res_other["status"], "active")

        # Closing sp1 allows sp2 to activate
        store._sprints["sp1"]["status"] = "closed"
        res2 = store._transition_sprint("sp2", "planned", "active")
        self.assertEqual(res2["status"], "active")

    @unittest.skipUnless(os.environ.get("SOV_AGILE_TEST_DSN"), "PG17 test DSN not configured")
    def test_pg17_unique_index_enforces_single_active_sprint(self) -> None:
        import psycopg

        from sov_agile.migrator import migrate

        mig_dir = Path(__file__).resolve().parents[1] / "migrations"
        with psycopg.connect(os.environ["SOV_AGILE_TEST_DSN"], autocommit=False) as conn:
            migrate(conn, mig_dir)
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT indexdef FROM pg_indexes WHERE indexname = 'sprints_one_active_per_program_idx'"
                )
                row = cur.fetchone()
                self.assertIsNotNone(row)
                self.assertIn("WHERE (status = 'active'::text)", str(row[0]))


if __name__ == "__main__":
    unittest.main()

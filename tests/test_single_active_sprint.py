"""Tests enforcing at most one active sprint per program (migration + Store guard)."""
from __future__ import annotations

import os
import unittest
import uuid
from pathlib import Path
from typing import Any

from sov_agile.store import AgileStore


class _FakeStore(AgileStore):
    """Minimal in-memory AgileStore harness matching real _one (raises LookupError) & _all contracts."""

    def __init__(self, sprints: dict[str, dict[str, Any]]) -> None:
        self._sprints = {k: dict(v) for k, v in sprints.items()}

    def _get(self, table: str, identifier: str) -> dict[str, Any]:
        assert table == "sprints"
        if identifier not in self._sprints:
            raise LookupError("record_not_found")
        return self._sprints[identifier]

    def _all(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        if sql.startswith("SELECT id FROM sprints WHERE program_code = %s AND status = 'active'"):
            prog, sid = params
            return [
                {"id": row["id"]}
                for row in self._sprints.values()
                if row["program_code"] == prog and row["status"] == "active" and row["id"] != sid
            ][:1]
        raise AssertionError(f"unexpected _all SQL: {sql}")

    def _one(self, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any]:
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
        raise LookupError("record_not_found")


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
        res1 = store._transition_sprint("sp1", "planned", "active")
        self.assertEqual(res1["status"], "active")

        with self.assertRaisesRegex(ValueError, "program_already_has_active_sprint"):
            store._transition_sprint("sp2", "planned", "active")
        with self.assertRaisesRegex(ValueError, "program_already_has_active_sprint"):
            store._transition_sprint("sp3", "paused", "active")

        res_other = store._transition_sprint("sp_other", "planned", "active")
        self.assertEqual(res_other["status"], "active")

        store._sprints["sp1"]["status"] = "closed"
        res2 = store._transition_sprint("sp2", "planned", "active")
        self.assertEqual(res2["status"], "active")

    @unittest.skipUnless(os.environ.get("SOV_AGILE_TEST_DSN"), "PG17 test DSN not configured")
    def test_pg17_store_and_unique_index_enforce_single_active_sprint(self) -> None:
        import psycopg

        from sov_agile.migrator import migrate

        dsn = os.environ["SOV_AGILE_TEST_DSN"]
        mig_dir = Path(__file__).resolve().parents[1] / "migrations"
        with psycopg.connect(dsn, autocommit=False) as conn:
            migrate(conn, mig_dir)
            with conn.cursor() as cur:
                cur.execute("SELECT indexdef FROM pg_indexes WHERE indexname = 'sprints_one_active_per_program_idx'")
                row = cur.fetchone()
                self.assertIsNotNone(row)
                self.assertIn("WHERE (status = 'active'::text)", str(row[0]))

        store = AgileStore(dsn)
        prog = f"S1_{uuid.uuid4().hex[:8].upper()}"
        store.upsert_program(prog, "Single Active Test", repo=f"sovereignworks/{prog.lower()}")
        sp1 = store.plan_sprint(prog, "Sprint 1", [])
        sp2 = store.plan_sprint(prog, "Sprint 2", [])
        started = store.start_sprint(sp1["id"])
        self.assertEqual(started["status"], "active")
        with self.assertRaisesRegex(ValueError, "program_already_has_active_sprint"):
            store.start_sprint(sp2["id"])
        store.pause_sprint(sp2["id"], reason="hold")
        with self.assertRaisesRegex(ValueError, "program_already_has_active_sprint"):
            store.resume_sprint(sp2["id"], reason="conflict")
        store.close_sprint(sp1["id"])
        resumed2 = store.resume_sprint(sp2["id"], reason="clear")
        self.assertEqual(resumed2["status"], "active")
        store.close_sprint(sp2["id"])


if __name__ == "__main__":
    unittest.main()

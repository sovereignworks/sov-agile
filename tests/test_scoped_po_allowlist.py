"""PG17 tests proving allowed_programs enforces program scope on ID-addressed PO operations."""
import os
import unittest
from uuid import uuid4

from sov_agile import db, migrator
from sov_agile.cli import DEFAULT_MIGRATIONS
from sov_agile.server import dispatch_authenticated
from sov_agile.store import AgileStore

DSN = os.environ.get("SOV_AGILE_TEST_DSN")


def _ensure_migrated(dsn: str) -> None:
    with db.connect(dsn) as conn:
        has_table = conn.execute("SELECT to_regclass('public.schema_migrations') AS reg").fetchone()["reg"]
        ver = (
            conn.execute("SELECT COALESCE(MAX(version), 0) AS ver FROM schema_migrations").fetchone()["ver"]
            if has_table
            else 0
        )
        conn.commit()
        if not has_table or ver < len(list(DEFAULT_MIGRATIONS.glob("*.sql"))):
            migrator.migrate(conn, DEFAULT_MIGRATIONS)


@unittest.skipUnless(DSN, "SOV_AGILE_TEST_DSN is not set")
class TestScopedPoAllowlistPg17(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        _ensure_migrated(DSN)

    def setUp(self):
        sfx = uuid4().hex[:8]
        self.canary = f"CANARY_{sfx.upper()}"
        self.other = f"OTHER_{sfx.upper()}"
        self.po = f"hq_po_{sfx}"
        self.store = AgileStore(DSN)
        self.store.upsert_principal(self.po, "po", "HQ PO Test")
        self.store.upsert_program(self.canary, "Canary Program")
        self.store.upsert_program(self.other, "Other Program")
        self.canary_vision = self.store.create_vision(self.canary, "Canary V1", "Body", authored_by=self.po)
        self.other_vision = self.store.create_vision(self.other, "Other V1", "Body", authored_by=self.po)
        self.other_story = self.store.create_story(
            self.other, self.other_vision["id"], "Other Story", "Body", actor_id=self.po
        )
        self.allow = frozenset((self.canary,))

    def _call(self, op: str, args: dict):
        return dispatch_authenticated(
            self.store, op, args, principal_id=self.po, scope="po", allowed_programs=self.allow
        )

    def test_canary_po_can_create_and_update_canary_only_and_cannot_sign_or_start_sprint(self):
        # list_programs is filtered strictly to allowed_programs.
        progs = [p["code"] for p in self._call("list_programs", {})["result"]]
        self.assertEqual(progs, [self.canary])

        # Create + update + history + lint + sha256 work on CANARY.
        created = self._call(
            "create_story",
            {"program_code": self.canary, "vision_id": self.canary_vision["id"], "title": "Throwaway", "body": "Initial"},
        )["result"]
        updated = self._call(
            "update_story",
            {"story_id": created["id"], "title": "Throwaway v2", "body": "Updated by HQ PO"},
        )["result"]
        self.assertEqual(updated["current_version"], 2)
        self.assertEqual(updated["title"], "Throwaway v2")

        hist = self._call("story_history", {"story_id": created["id"]})["result"]
        self.assertEqual(hist["story"]["id"], created["id"])
        self.assertEqual(hist["story_events"][-1]["actor_id"], self.po)
        self.assertEqual(self._call("lint_story", {"story_id": created["id"]})["result"]["story_id"], created["id"])
        self.assertTrue(self._call("artifact_content_sha256", {"artifact_kind": "story", "artifact_id": created["id"]})["result"])

        # Cross-program writes & reads (including conflicting program_code + ID or multi-ID lists) are hard-blocked.
        other_before = self.store.story_history(self.other_story["id"])["story"]
        for op, args in (
            ("query_backlog", {}),
            ("query_backlog", {"program_code": self.other}),
            ("create_story", {"program_code": self.other, "vision_id": self.other_vision["id"], "title": "Bad", "body": "No"}),
            ("create_story", {"program_code": self.canary, "vision_id": self.other_vision["id"], "title": "Conflict", "body": "No"}),
            ("create_story", {"program_code": self.canary, "vision_id": self.canary_vision["id"], "parent_story_id": self.other_story["id"], "title": "ConflictParent", "body": "No"}),
            ("update_story", {"story_id": self.other_story["id"], "title": "Tamper"}),
            ("update_story", {"program_code": self.canary, "story_id": self.other_story["id"], "title": "ConflictUpdate"}),
            ("story_history", {"story_id": self.other_story["id"]}),
            ("lint_story", {"story_id": self.other_story["id"]}),
            ("revise_vision", {"vision_id": self.other_vision["id"], "title": "Bad", "body": "No"}),
            ("revise_vision", {"program_code": self.canary, "vision_id": self.other_vision["id"], "title": "ConflictVision", "body": "No"}),
            ("upsert_program", {"code": self.other, "title": "Bad"}),
            ("artifact_content_sha256", {"artifact_kind": "story", "artifact_id": self.other_story["id"]}),
            ("update_story", {"story_id": "nonexistent-story-id", "title": "Probe"}),
            ("plan_sprint", {"program_code": self.canary, "goal": "Smuggle", "story_ids": [created["id"], self.other_story["id"]]}),
            ("rank_stories", {"program_code": self.canary, "ordered_story_ids": [created["id"], self.other_story["id"]]}),
        ):
            with self.assertRaises(PermissionError, msg=f"expected program_not_allowed for {op}") as ctx:
                self._call(op, args)
            self.assertEqual(str(ctx.exception), "program_not_allowed")
        # Verify the outside story record is completely unchanged after every denied call.
        other_after = self.store.story_history(self.other_story["id"])["story"]
        self.assertEqual(other_after["title"], other_before["title"])
        self.assertEqual(other_after["current_version"], other_before["current_version"])

        # Forbidden PO governance actions stay hard-blocked.
        sprint = self._call(
            "plan_sprint", {"program_code": self.canary, "goal": "Test", "story_ids": [created["id"]]}
        )["result"]
        with self.assertRaises(PermissionError) as ctx:
            self._call("sign_approval", {"program_code": self.canary, "artifact_kind": "story", "artifact_id": created["id"]})
        self.assertEqual(str(ctx.exception), "human_scope_required")
        for forbidden_op, args in (
            ("start_sprint", {"sprint_id": sprint["id"]}),
            ("resume_sprint", {"sprint_id": sprint["id"]}),
            ("transition_story", {"story_id": created["id"], "new_status": "in_progress"}),
        ):
            with self.assertRaises(PermissionError) as ctx:
                self._call(forbidden_op, args)
            self.assertEqual(str(ctx.exception), "insufficient_scope")

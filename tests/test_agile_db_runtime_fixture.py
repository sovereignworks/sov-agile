"""Repeatable restricted-role PG17 CI fixture for AGILE-DB-RUNTIME verification."""
from __future__ import annotations

import json
import os
import re
import secrets
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.request
from pathlib import Path

import psycopg
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from sov_agile import migrator, server
from sov_agile.store import AgileStore

REPO_ROOT = Path(__file__).resolve().parents[1]
GRANTS_SQL_PATH = REPO_ROOT / "ops" / "agile_runtime_grants.sql"
ROLLBACK_SQL_PATH = REPO_ROOT / "ops" / "agile_runtime_grants_rollback.sql"
PG17_BIN = Path("/usr/lib/postgresql/17/bin")


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _dsn_with_role(base_dsn: str, role: str, password: str) -> str:
    return make_conninfo(base_dsn, user=role, password=password)


def _render_grant_sql(path: Path, role_name: str) -> list[str]:
    if not re.fullmatch(r"[a-z][a-z0-9_]{2,48}", role_name):
        raise ValueError(f"invalid_role_name:{role_name}")
    raw_lines = [ln for ln in path.read_text(encoding="utf-8").splitlines() if not ln.lstrip().startswith("--")]
    body = "\n".join(raw_lines).replace(":runtime_role", role_name)
    return [stmt.strip() for stmt in body.split(";") if stmt.strip()]


def _start_ephemeral_pg17() -> tuple[str, str, tempfile.TemporaryDirectory[str]]:
    """Start a completely isolated user-space PG17 cluster (zero access to host production DB)."""
    tmp = tempfile.TemporaryDirectory(prefix="sov_agile_rt_pg17_")
    root = Path(tmp.name)
    pgdata = root / "pgdata"
    sockdir = root / "sock"
    sockdir.mkdir(mode=0o700)
    port = _free_port()
    pwfile = root / "pgpass"
    pwfile.write_text("ownerpass\n", encoding="utf-8")
    os.chmod(pwfile, 0o600)
    subprocess.run(
        [str(PG17_BIN / "initdb"), "-D", str(pgdata), "-U", "sovagile_owner", "--auth=scram-sha-256", f"--pwfile={pwfile}"],
        check=True, capture_output=True, text=True,
    )
    subprocess.run(
        [
            str(PG17_BIN / "pg_ctl"), "-D", str(pgdata), "-l", str(root / "pg.log"),
            "-o", f"-h 127.0.0.1 -p {port} -k {sockdir}", "start",
        ],
        check=True, capture_output=True, text=True,
    )
    admin_dsn = f"postgresql://sovagile_owner:ownerpass@127.0.0.1:{port}/postgres"
    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        conn.execute("CREATE DATABASE sov_agile_fixture_test OWNER sovagile_owner")
    owner_dsn = f"postgresql://sovagile_owner:ownerpass@127.0.0.1:{port}/sov_agile_fixture_test"
    return owner_dsn, str(pgdata), tmp


def _http_rpc(base_url: str, token: str, op: str, args: dict) -> tuple[int, dict]:
    req = urllib.request.Request(
        f"{base_url}/v1/rpc",
        data=json.dumps({"schema_version": 1, "op": op, "args": args}).encode("utf-8"),
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


class TestAgileDbRuntimeFixture(unittest.TestCase):
    owner_dsn: str
    runtime_dsn: str
    runtime_role: str
    _ephemeral_pgdata: str | None = None
    _ephemeral_tmp: tempfile.TemporaryDirectory[str] | None = None
    _missing_grants_sql: bool = False

    @classmethod
    def setUpClass(cls) -> None:
        if not GRANTS_SQL_PATH.is_file() or not ROLLBACK_SQL_PATH.is_file():
            cls._missing_grants_sql = True
            return
        env_dsn = os.environ.get("SOV_AGILE_TEST_DSN", "").strip()
        if env_dsn:
            cls.owner_dsn = env_dsn
        elif (PG17_BIN / "initdb").is_file():
            cls.owner_dsn, cls._ephemeral_pgdata, cls._ephemeral_tmp = _start_ephemeral_pg17()
            cls.addClassCleanup(cls._cleanup_ephemeral)
        else:
            raise unittest.SkipTest("Neither SOV_AGILE_TEST_DSN nor local PG17 initdb available")

        with psycopg.connect(cls.owner_dsn) as conn:
            conn.commit()
            migrator.migrate(conn, REPO_ROOT / "migrations")

        sfx = secrets.token_hex(4)
        cls.runtime_role = f"sov_agile_rt_{sfx}"
        rt_pass = f"Rt_{secrets.token_hex(8)}"
        cls.runtime_dsn = _dsn_with_role(cls.owner_dsn, cls.runtime_role, rt_pass)

        with psycopg.connect(cls.owner_dsn, autocommit=True) as conn:
            conn.execute(
                f"CREATE ROLE {cls.runtime_role} LOGIN PASSWORD '{rt_pass}' NOSUPERUSER NOCREATEDB NOCREATEROLE"
            )
            for stmt in _render_grant_sql(GRANTS_SQL_PATH, cls.runtime_role):
                conn.execute(stmt)

        # Bootstrap principals strictly as table owner (never as runtime role)
        owner_store = AgileStore(cls.owner_dsn)
        cls.sfx = sfx
        cls.mark = f"mark-{sfx}"
        cls.po = f"po-{sfx}"
        cls.author = f"author-{sfx}"
        cls.reviewer = f"rev-{sfx}"
        cls.arch = f"arch-{sfx}"
        cls.prog = f"RT{sfx.upper()[:6]}"
        owner_store.upsert_principal(cls.mark, "human", "Mark Human")
        owner_store.upsert_principal(cls.po, "po", "PO", model_family="google")
        owner_store.upsert_principal(cls.author, "agent", "Author", model_family="openai")
        owner_store.upsert_principal(cls.reviewer, "agent", "Reviewer", model_family="anthropic")
        owner_store.upsert_principal(cls.arch, "agent", "Architect", model_family="openai")
        owner_store.upsert_program(cls.prog, "Runtime Restricted Program")

    @classmethod
    def _cleanup_ephemeral(cls) -> None:
        if cls._ephemeral_pgdata:
            subprocess.run(
                [str(PG17_BIN / "pg_ctl"), "-D", cls._ephemeral_pgdata, "-m", "fast", "stop"],
                check=False, capture_output=True, text=True,
            )
            cls._ephemeral_pgdata = None
        if cls._ephemeral_tmp is not None:
            cls._ephemeral_tmp.cleanup()
            cls._ephemeral_tmp = None

    @classmethod
    def tearDownClass(cls) -> None:
        if cls._ephemeral_pgdata or cls._ephemeral_tmp is not None:
            cls._cleanup_ephemeral()
        elif getattr(cls, "owner_dsn", None) and getattr(cls, "runtime_role", None):
            with psycopg.connect(cls.owner_dsn, autocommit=True) as conn:
                for stmt in _render_grant_sql(ROLLBACK_SQL_PATH, cls.runtime_role):
                    conn.execute(stmt)
                conn.execute(f"DROP ROLE IF EXISTS {cls.runtime_role}")

    def test_01_privilege_catalog_and_zero_delete_and_future_migration_deny(self) -> None:
        self.assertFalse(self._missing_grants_sql, "ops/agile_runtime_grants.sql missing")
        kw_dsn = _dsn_with_role("host=127.0.0.1 port=5432 dbname=agile_test user=owner", "rt_u", "rt_p")
        kw_parsed = conninfo_to_dict(kw_dsn)
        self.assertEqual(kw_parsed.get("user"), "rt_u")
        self.assertEqual(kw_parsed.get("password"), "rt_p")
        self.assertEqual(kw_parsed.get("dbname"), "agile_test")
        with psycopg.connect(self.owner_dsn) as conn:
            role_row = conn.execute(
                "SELECT rolsuper, rolcreatedb, rolcreaterole FROM pg_roles WHERE rolname = %s",
                (self.runtime_role,),
            ).fetchone()
            self.assertEqual(role_row, (False, False, False))

            owned = conn.execute(
                "SELECT count(*) FROM pg_tables WHERE schemaname = 'public' AND tableowner = %s",
                (self.runtime_role,),
            ).fetchone()
            self.assertEqual(owned[0], 0)

            default_acls = conn.execute("SELECT count(*) FROM pg_default_acl").fetchone()
            self.assertEqual(default_acls[0], 0)

            grants = conn.execute(
                "SELECT table_name, privilege_type FROM information_schema.role_table_grants "
                "WHERE grantee = %s AND table_schema = 'public'",
                (self.runtime_role,),
            ).fetchall()
            by_table: dict[str, set[str]] = {}
            for tbl, priv in grants:
                by_table.setdefault(tbl, set()).add(priv)

            # ZERO DELETE on ANY table
            delete_tables = [t for t, p in by_table.items() if "DELETE" in p]
            self.assertEqual(delete_tables, [], f"unexpected DELETE grants: {delete_tables}")

            # Append-only & metadata tables have zero UPDATE
            self.assertEqual(by_table.get("schema_migrations"), {"SELECT"})
            self.assertEqual(by_table.get("feature_orphans"), {"SELECT"})
            for append_only in ("planning_item_revisions", "story_events", "vision_versions", "sprint_stories"):
                self.assertEqual(by_table.get(append_only), {"SELECT", "INSERT"}, append_only)
            self.assertEqual(by_table.get("principals"), {"SELECT", "UPDATE"})

            # Sequence USAGE on story_events_id_seq
            seq_ok = conn.execute(
                "SELECT has_sequence_privilege(%s, 'public.story_events_id_seq', 'USAGE')",
                (self.runtime_role,),
            ).fetchone()
            self.assertTrue(seq_ok[0])

            # Future migration table defaults to deny-all for runtime role
            conn.execute("CREATE TABLE public.future_0005_probe (id TEXT PRIMARY KEY)")
            conn.commit()
        try:
            with psycopg.connect(self.runtime_dsn) as rt_conn:
                with self.assertRaises(psycopg.errors.InsufficientPrivilege):
                    rt_conn.execute("SELECT * FROM public.future_0005_probe")
                rt_conn.rollback()
        finally:
            with psycopg.connect(self.owner_dsn, autocommit=True) as conn:
                conn.execute("DROP TABLE IF EXISTS public.future_0005_probe")

    def test_02_story_lifecycle_sequence_feature_orphans_and_negative_sql(self) -> None:
        self.assertFalse(self._missing_grants_sql, "ops/agile_runtime_grants.sql missing")
        rt = AgileStore(self.runtime_dsn)
        rt.upsert_program(self.prog, "Runtime Restricted Program")
        vis = rt.create_vision(self.prog, "Vision 1", "Body", authored_by=self.po)
        mvp = rt.create_mvp(self.prog, vis["id"], "MVP 1")
        # Exercises story_events_id_seq USAGE via BIGSERIAL INSERT
        story = rt.create_story(
            self.prog, vis["id"], "Story 1", "Given X When Y Then Z",
            mvp_id=mvp["id"], actor_id=self.po,
        )
        rt.update_story(story["id"], title="Story 1 Updated", actor_id=self.po)
        rt.transition_story(story["id"], "ready", actor_id=self.po)
        rt.transition_story(story["id"], "in_progress", actor_id=self.author)
        rt.transition_story(story["id"], "in_review", actor_id=self.author)

        # Exercises feature_orphans view SELECT
        backlog = rt.query_backlog(program_code=self.prog, include_orphans=True)
        self.assertEqual(len(backlog), 1)
        self.assertIn("is_orphan", backlog[0])

        ev = rt.record_evidence(story["id"], "test", True, "passed", recorded_by=self.author, exit_code=0)
        deliv = rt.record_delivery(
            story["id"], "sovereignworks/test", "a" * 40, "local",
            evidence_ids=[ev["id"]], delivered_by=self.author,
        )
        rev = rt.request_review(story["id"], "a" * 40, author_id=self.author)
        rt.claim_review(rev["id"], self.reviewer)
        rt.record_review_verdict(rev["id"], self.reviewer, "approved", "lgtm")
        rt.record_review_merge(rev["id"], "a" * 40, current_target_sha="a" * 40, actor_id=self.po)
        rt.transition_story(story["id"], "verified", actor_id=self.author)
        sha = rt.artifact_content_sha256("story", story["id"])
        rt.sign_approval(self.prog, "story", story["id"], sha, "approved", "Mark approves", self.mark)
        rt.transition_story(story["id"], "done", actor_id=self.mark)
        rt.record_observation(deliv["id"], "observation", "looks good", recorded_by=self.author)
        rt.po_remember(self.prog, self.po, "turn_summary", "keep minimal grants")
        self.assertGreaterEqual(len(rt.po_recall(self.prog, self.po, max_privacy_tier="local_only")), 1)
        hist = rt.story_history(story["id"])
        self.assertGreaterEqual(len(hist["story_events"]), 5)

        # Negative least-privilege checks under restricted runtime role (API + SQL)
        with self.assertRaises(psycopg.errors.InsufficientPrivilege):
            rt.upsert_principal(f"evil-human-{self.sfx}", "human", "Evil Human")
        with psycopg.connect(self.runtime_dsn) as conn:
            with self.assertRaises(psycopg.errors.InsufficientPrivilege):
                conn.execute("CREATE TABLE evil_runtime_ddl (x INT)")
            conn.rollback()
            for bad_sql in (
                "DELETE FROM stories WHERE id = %s",
                "UPDATE story_events SET event_type = 'tamper' WHERE story_id = %s",
                "DELETE FROM story_events WHERE story_id = %s",
                "INSERT INTO principals (id, kind, display_name) VALUES (%s, 'human', 'Evil')",
                "INSERT INTO schema_migrations (version, filename, sha256) VALUES (999, 'x.sql', %s)",
            ):
                with self.assertRaises(psycopg.errors.InsufficientPrivilege, msg=bad_sql):
                    conn.execute(bad_sql, (story["id"],))
                conn.rollback()

    def test_03_planning_history_protections_inbox_doctor_restart_and_rollback(self) -> None:
        self.assertFalse(self._missing_grants_sql, "ops/agile_runtime_grants.sql missing")
        tok_arch = f"tok-arch-{self.sfx}"
        tok_po = f"tok-po-{self.sfx}"
        tokens = {
            tok_arch: {"principal": self.arch, "scope": "architect_planner", "allowed_programs": [self.prog]},
            tok_po: {"principal": self.po, "scope": "po"},
        }

        def _serve(dsn: str):
            httpd = server.create_server(AgileStore(dsn), tokens, host="127.0.0.1", port=0)
            th = threading.Thread(target=httpd.serve_forever, daemon=True)
            th.start()
            return httpd, th, f"http://127.0.0.1:{httpd.server_address[1]}"

        # 1. Server #1 on restricted runtime DSN: planning item v1->v2 + Inbox post
        srv1, th1, url1 = _serve(self.runtime_dsn)
        try:
            st, created = _http_rpc(url1, tok_arch, "create_planning_item", {
                "program_code": self.prog, "kind": "idea", "title": "Runtime cutover",
                "body": "Initial body", "idempotency_key": f"rt-plan-{self.sfx}",
            })
            self.assertEqual(st, 200)
            item_id = created["result"]["id"]
            st2, upd = _http_rpc(url1, tok_arch, "update_planning_item", {
                "program_code": self.prog, "item_id": item_id, "expected_version": 1,
                "body": "Updated body", "change_note": "v2 under runtime role",
            })
            self.assertEqual(st2, 200)
            self.assertEqual(upd["result"]["version"], 2)

            st3, posted = _http_rpc(url1, tok_arch, "post_handoff", {
                "recipient": self.po, "topic": "Runtime Inbox Check",
                "body": "Verify persistence across restart.", "ref_id": f"rt-{self.sfx}",
            })
            self.assertEqual(st3, 200)
            handoff_id = posted["result"]["id"]
        finally:
            srv1.shutdown()
            th1.join(timeout=5)
            srv1.server_close()

        # 2. Planning history immutability: runtime role gets InsufficientPrivilege; owner hits trigger
        with psycopg.connect(self.runtime_dsn) as conn:
            for stmt in (
                "UPDATE planning_item_revisions SET title = 'x' WHERE item_id = %s",
                "DELETE FROM planning_item_revisions WHERE item_id = %s",
                "DELETE FROM planning_items WHERE id = %s",
            ):
                with self.assertRaises(psycopg.errors.InsufficientPrivilege, msg=stmt):
                    conn.execute(stmt, (item_id,))
                conn.rollback()
        with psycopg.connect(self.owner_dsn) as conn:
            with self.assertRaisesRegex(psycopg.errors.RaiseException, "planning_item_revisions_append_only"):
                conn.execute("UPDATE planning_item_revisions SET title = 'x' WHERE item_id = %s", (item_id,))
            conn.rollback()

        # 3. CLI doctor under restricted runtime DSN
        with tempfile.TemporaryDirectory() as td:
            dsn_file = Path(td) / "rt_dsn"
            dsn_file.write_text(self.runtime_dsn, encoding="utf-8")
            os.chmod(dsn_file, 0o400)
            proc = subprocess.run(
                [sys.executable, "-m", "sov_agile", "doctor", "--dsn-file", str(dsn_file)],
                cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=30, check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            doc = json.loads(proc.stdout.strip().splitlines()[-1])
            self.assertTrue(doc["ok"], doc)
            self.assertFalse(doc["is_superuser"], doc)
            self.assertEqual(doc["migrations"]["pending"], [], doc)
            self.assertEqual(doc["missing_views"], [], doc)

        # 4. Restart: fresh Server #2 on restricted runtime DSN reads planning history & replies to Inbox
        srv2, th2, url2 = _serve(self.runtime_dsn)
        try:
            st_g, got = _http_rpc(url2, tok_arch, "get_planning_item", {
                "program_code": self.prog, "item_id": item_id, "include_history": True,
            })
            self.assertEqual(st_g, 200)
            self.assertEqual([r["version"] for r in got["result"]["revisions"]], [1, 2])
            st_r, rep = _http_rpc(url2, tok_po, "reply_handoff", {
                "handoff_id": handoff_id, "reply_text": "Verified after runtime restart.",
            })
            self.assertEqual(st_r, 200)
            self.assertEqual(rep["result"]["status"], "replied")
            st_c, chg = _http_rpc(url2, tok_arch, "list_handoff_changes", {"limit": 10})
            self.assertEqual(st_c, 200)
            self.assertTrue(any(it["id"] == handoff_id for it in chg["result"]["items"]))
        finally:
            srv2.shutdown()
            th2.join(timeout=5)
            srv2.server_close()

        # 5. Rollback verification: switch server back to owner DSN + revoke runtime grants
        with psycopg.connect(self.owner_dsn, autocommit=True) as conn:
            for stmt in _render_grant_sql(ROLLBACK_SQL_PATH, self.runtime_role):
                conn.execute(stmt)
        with psycopg.connect(self.runtime_dsn) as conn:
            with self.assertRaises(psycopg.errors.InsufficientPrivilege):
                conn.execute("SELECT count(*) FROM stories")
            conn.rollback()

        srv3, th3, url3 = _serve(self.owner_dsn)
        try:
            with urllib.request.urlopen(f"{url3}/health", timeout=10) as r:
                self.assertEqual(r.status, 200)
            st_rb, got_rb = _http_rpc(url3, tok_arch, "get_planning_item", {
                "program_code": self.prog, "item_id": item_id, "include_history": True,
            })
            self.assertEqual(st_rb, 200)
            self.assertEqual(len(got_rb["result"]["revisions"]), 2)
        finally:
            srv3.shutdown()
            th3.join(timeout=5)
            srv3.server_close()
            # Re-apply grants so test execution order independence is preserved if re-run
            with psycopg.connect(self.owner_dsn, autocommit=True) as conn:
                for stmt in _render_grant_sql(GRANTS_SQL_PATH, self.runtime_role):
                    conn.execute(stmt)


if __name__ == "__main__":
    unittest.main()

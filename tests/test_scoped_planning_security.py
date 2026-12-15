"""Real PG17 + HTTP + MCP + stdio parity & least-privilege security tests for Option A planning items."""
import http.client
import json
import os
import threading
import unittest
from urllib.parse import urlparse
from uuid import uuid4

import psycopg

from sov_agile import cli, db, migrator, server
from sov_agile.cli import DEFAULT_MIGRATIONS
from sov_agile.server import (
    INBOX_OPS,
    READ_OPS,
    SCOPE_OPS,
    create_server,
    dispatch_authenticated,
)
from sov_agile.store import AgileStore

DSN = os.environ.get("SOV_AGILE_TEST_DSN")
RUNTIME_DSN = os.environ.get("SOV_AGILE_RUNTIME_DSN")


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
class TestScopedPlanningSecurityPg17(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        _ensure_migrated(DSN)

    def setUp(self):
        sfx = uuid4().hex[:8]
        self.prog = f"SOVWORKS_{sfx.upper()}"
        self.other_prog = f"PRIVATE_{sfx.upper()}"
        self.mark = f"mark-{sfx}"
        self.arch = f"arch-{sfx}"
        self.neon = f"neon-{sfx}"
        self.reader = f"reader-{sfx}"
        self.factory = f"factory-{sfx}"
        self.po = f"po-{sfx}"
        self.inbox = f"inbox-{sfx}"
        self.store = AgileStore(DSN)
        self.store.upsert_principal(self.mark, "human", "Mark")
        self.store.upsert_principal(self.arch, "agent", "Architect", model_family="openai")
        self.store.upsert_principal(self.neon, "service", "Neon Admin")
        self.store.upsert_principal(self.reader, "agent", "Reader", model_family="google")
        self.store.upsert_principal(self.factory, "agent", "Factory", model_family="google")
        self.store.upsert_principal(self.po, "po", "PO", model_family="anthropic")
        self.store.upsert_principal(self.inbox, "agent", "InboxOnly", model_family="xai")
        self.store.upsert_program(self.prog, "Dedicated Planning Scope")
        self.store.upsert_program(self.other_prog, "Private Other Product")

        self.tokens = {
            f"tok-mark-{sfx}": {"principal": self.mark, "scope": "human"},
            f"tok-arch-{sfx}": {"principal": self.arch, "scope": "architect_planner", "allowed_programs": [self.prog]},
            f"tok-neon-{sfx}": {"principal": self.neon, "scope": "admin"},
            f"tok-reader-{sfx}": {"principal": self.reader, "scope": "reader"},
            f"tok-factory-{sfx}": {"principal": self.factory, "scope": "factory"},
            f"tok-po-{sfx}": {"principal": self.po, "scope": "po"},
            f"tok-inbox-{sfx}": {"principal": self.inbox, "scope": "inbox_only"},
        }
        (
            self.mark_tok,
            self.arch_tok,
            self.neon_tok,
            self.reader_tok,
            self.factory_tok,
            self.po_tok,
            self.inbox_tok,
        ) = self.tokens.keys()
        self.port = None

    def _start_server(self):
        self.assertIn("architect_planner", SCOPE_OPS)
        self.assertTrue(hasattr(self.store, "create_planning_item"))
        srv = create_server(self.store, self.tokens, host="127.0.0.1", port=0)
        self.port = srv.server_address[1]
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)

    def _rpc(self, token, op, args):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        payload = json.dumps({"schema_version": 1, "op": op, "args": args}).encode("utf-8")
        try:
            conn.request("POST", "/v1/rpc", body=payload, headers={
                "Authorization": f"Bearer {token}", "Content-Type": "application/json",
            })
            resp = conn.getresponse()
            return resp.status, json.loads(resp.read().decode("utf-8"))
        finally:
            conn.close()

    def _mcp(self, token, method, params=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        payload = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}}).encode("utf-8")
        try:
            conn.request("POST", "/mcp", body=payload, headers={
                "Authorization": f"Bearer {token}", "Content-Type": "application/json", "Accept": "application/json",
            })
            resp = conn.getresponse()
            return resp.status, json.loads(resp.read().decode("utf-8"))
        finally:
            conn.close()

    def test_scope_isolation_mcp_and_stdio_parity_and_zero_accidental_role_visibility(self):
        self._start_server()
        # Seed a planning item in the private OTHER program via human token
        st_priv, out_priv = self._rpc(self.mark_tok, "create_planning_item", {
            "program_code": self.other_prog, "kind": "idea", "title": "Private secret",
            "body": "Must never be visible to architect_planner.", "idempotency_key": "priv-1",
        })
        self.assertEqual(st_priv, 200)
        priv_id = out_priv["result"]["id"]

        # 1. HTTP /mcp AND stdio MCP (GET /v1/tools) parity: architect_planner gets exact 8 tools
        st_tl, tl = self._mcp(self.arch_tok, "tools/list")
        self.assertEqual(st_tl, 200)
        self.assertEqual({t["name"] for t in tl["result"]["tools"]}, INBOX_OPS | server.PLANNING_OPS)
        self.assertEqual(self._mcp(self.arch_tok, "prompts/list")[1]["result"]["prompts"], [])
        self.assertEqual(self._mcp(self.arch_tok, "resources/list")[1]["result"]["resources"], [])
        self.assertEqual(self._mcp(self.arch_tok, "prompts/get", {"name": "architecture"})[0], 403)

        base_url = urlparse(f"http://127.0.0.1:{self.port}")
        req = {"jsonrpc": "2.0", "id": 7, "method": "tools/list", "params": {}}
        arch_stdio = cli.handle_mcp_message(base_url, req, token=self.arch_tok)
        self.assertEqual({t["name"] for t in arch_stdio["result"]["tools"]}, INBOX_OPS | server.PLANNING_OPS)
        reader_stdio = cli.handle_mcp_message(base_url, req, token=self.reader_tok)
        self.assertEqual({t["name"] for t in reader_stdio["result"]["tools"]}, READ_OPS)
        inbox_stdio = cli.handle_mcp_message(base_url, req, token=self.inbox_tok)
        self.assertEqual({t["name"] for t in inbox_stdio["result"]["tools"]}, INBOX_OPS)
        for label, tok in (("factory", self.factory_tok), ("po", self.po_tok)):
            stdio_names = {t["name"] for t in cli.handle_mcp_message(base_url, req, token=tok)["result"]["tools"]}
            self.assertFalse(stdio_names & server.PLANNING_OPS, label)

        # 2. architect_planner blocked (403) on ALL non-planning/non-inbox ops (HTTP + MCP)
        for op, args in (
            ("list_programs", {}),
            ("query_backlog", {"program_code": self.prog}),
            ("list_visions", {"program_code": self.prog}),
            ("list_sprints", {"program_code": self.prog}),
            ("upsert_program", {"code": self.prog, "title": "Tamper"}),
            ("record_decision", {"program_code": self.prog, "title": "T", "rationale": "R"}),
            ("po_recall", {"program_code": self.prog}),
            ("sign_approval", {"program_code": self.prog, "artifact_kind": "vision", "artifact_id": "x", "verbatim_quote": "y"}),
        ):
            self.assertEqual(self._rpc(self.arch_tok, op, args)[0], 403, f"RPC {op}")
            self.assertEqual(self._mcp(self.arch_tok, "tools/call", {"name": op, "arguments": args})[0], 403, f"MCP {op}")

        # 3. architect_planner blocked (403) on OTHER program and cannot probe priv_id via allowed program (404)
        for op, args in (
            ("list_planning_items", {"program_code": self.other_prog}),
            ("get_planning_item", {"program_code": self.other_prog, "item_id": priv_id}),
            ("create_planning_item", {"program_code": self.other_prog, "kind": "idea", "title": "X", "body": "Y", "idempotency_key": "k1"}),
            ("update_planning_item", {"program_code": self.other_prog, "item_id": priv_id, "expected_version": 1, "title": "Z"}),
        ):
            self.assertEqual(self._rpc(self.arch_tok, op, args)[0], 403, f"cross-prog RPC {op}")
            self.assertEqual(self._mcp(self.arch_tok, "tools/call", {"name": op, "arguments": args})[0], 403, f"cross-prog MCP {op}")
        self.assertEqual(self._rpc(self.arch_tok, "get_planning_item", {"program_code": self.prog, "item_id": priv_id})[0], 404)

        # 4. Spoofing actor_id rejected (403); defense-in-depth rejects direct call with empty allowlist
        self.assertEqual(self._rpc(self.arch_tok, "create_planning_item", {
            "program_code": self.prog, "kind": "idea", "title": "Spoof", "body": "Body",
            "idempotency_key": "spoof-1", "actor_id": self.mark,
        })[0], 403)
        with self.assertRaises(PermissionError):
            dispatch_authenticated(
                self.store, "list_planning_items", {"program_code": self.prog},
                principal_id=self.arch, scope="architect_planner", allowed_programs=None,
            )

        # 5. Inbox preserved for architect_planner & zero accidental RPC visibility for existing roles
        st_h, out_h = self._mcp(self.arch_tok, "tools/call", {
            "name": "post_handoff",
            "arguments": {"recipient": self.mark, "topic": "Planning ready", "body": "Check SOVWORKS item."},
        })
        self.assertEqual(st_h, 200)
        self.assertFalse(out_h["result"]["isError"])
        for label, tok in (("inbox_only", self.inbox_tok), ("reader", self.reader_tok), ("factory", self.factory_tok), ("po", self.po_tok)):
            self.assertEqual(self._rpc(tok, "list_planning_items", {"program_code": self.prog})[0], 403, label)
            self.assertEqual(self._rpc(tok, "create_planning_item", {
                "program_code": self.prog, "kind": "idea", "title": "X", "body": "Y", "idempotency_key": f"no-{label}",
            })[0], 403, label)
        self.assertEqual(self._rpc(self.neon_tok, "list_planning_items", {"program_code": self.prog})[0], 200)
        self.assertEqual(self._rpc(self.mark_tok, "get_planning_item", {"program_code": self.other_prog, "item_id": priv_id})[0], 200)

    def test_least_privilege_non_owner_runtime_role_and_append_only_revisions(self):
        self.assertTrue(hasattr(AgileStore, "create_planning_item"))
        role_name = f"sov_agile_plan_lp_{uuid4().hex[:8]}"
        role_pw = f"lp_{uuid4().hex[:12]}"
        conn_params = psycopg.conninfo.conninfo_to_dict(DSN)
        conn_params["user"] = role_name
        conn_params["password"] = role_pw
        lp_dsn = psycopg.conninfo.make_conninfo(**conn_params)
        with psycopg.connect(DSN, autocommit=True) as admin_conn:
            admin_conn.execute(
                f"CREATE ROLE {role_name} LOGIN PASSWORD '{role_pw}' NOSUPERUSER NOCREATEDB NOCREATEROLE"
            )
            admin_conn.execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC")
            admin_conn.execute(f"GRANT USAGE ON SCHEMA public TO {role_name}")
            admin_conn.execute(f"GRANT SELECT ON TABLE programs, principals TO {role_name}")
            admin_conn.execute(f"REVOKE ALL ON TABLE planning_items FROM {role_name}, PUBLIC")
            admin_conn.execute(f"GRANT SELECT, INSERT, UPDATE ON TABLE planning_items TO {role_name}")
            admin_conn.execute(f"REVOKE ALL ON TABLE planning_item_revisions FROM {role_name}, PUBLIC")
            admin_conn.execute(f"GRANT SELECT, INSERT ON TABLE planning_item_revisions TO {role_name}")
        try:
            lp_store = AgileStore(lp_dsn)
            item = lp_store.create_planning_item(
                self.prog, "plan", "Runtime least-privilege test",
                "Verified under non-owner least-privilege role.", "rt-least-priv-1",
                rationale="Revisions must allow SELECT and INSERT only.", actor_id=self.arch,
            )
            updated = lp_store.update_planning_item(
                self.prog, item["id"], 1, status="active",
                change_note="Promoted by least-privilege role", actor_id=self.arch,
            )
            self.assertEqual(updated["version"], 2)
            fetched = lp_store.get_planning_item(self.prog, item["id"], include_history=True)
            self.assertEqual([r["version"] for r in fetched["revisions"]], [1, 2])
            listed = lp_store.list_planning_items(self.prog, search_text="least-privilege", limit=10)
            self.assertEqual([r["id"] for r in listed], [item["id"]])

            with psycopg.connect(lp_dsn) as conn:
                for sql_stmt in (
                    "UPDATE planning_item_revisions SET title = 'tamper' WHERE item_id = %s",
                    "DELETE FROM planning_item_revisions WHERE item_id = %s",
                    "DELETE FROM planning_items WHERE id = %s",
                ):
                    with self.assertRaises(psycopg.errors.InsufficientPrivilege, msg=sql_stmt):
                        conn.execute(sql_stmt, (item["id"],))
                    conn.rollback()
                for ddl_stmt in (
                    "TRUNCATE planning_item_revisions",
                    "TRUNCATE planning_items",
                    "CREATE TABLE evil_planning_ddl (x INT)",
                ):
                    with self.assertRaises(psycopg.errors.InsufficientPrivilege, msg=ddl_stmt):
                        conn.execute(ddl_stmt)
                    conn.rollback()

            if RUNTIME_DSN:
                rt_store = AgileStore(RUNTIME_DSN)
                rt_item = rt_store.create_planning_item(
                    self.prog, "idea", "Ambient runtime check",
                    "Verified under SOV_AGILE_RUNTIME_DSN.", "rt-ambient-1", actor_id=self.arch,
                )
                self.assertEqual(rt_store.get_planning_item(self.prog, rt_item["id"])["version"], 1)
                with psycopg.connect(RUNTIME_DSN) as rt_conn:
                    for sql_stmt in (
                        "UPDATE planning_item_revisions SET title = 'tamper' WHERE item_id = %s",
                        "DELETE FROM planning_item_revisions WHERE item_id = %s",
                    ):
                        with self.assertRaises(
                            (psycopg.errors.InsufficientPrivilege, psycopg.errors.RaiseException), msg=sql_stmt,
                        ):
                            rt_conn.execute(sql_stmt, (rt_item["id"],))
                        rt_conn.rollback()
                    for ddl_stmt in ("TRUNCATE planning_item_revisions", "CREATE TABLE evil_ambient_ddl (x INT)"):
                        with self.assertRaises(psycopg.errors.InsufficientPrivilege, msg=ddl_stmt):
                            rt_conn.execute(ddl_stmt)
                        rt_conn.rollback()

            with psycopg.connect(DSN) as owner_conn:
                for mut_stmt in (
                    "UPDATE planning_item_revisions SET title = 'owner-tamper' WHERE item_id = %s",
                    "DELETE FROM planning_item_revisions WHERE item_id = %s",
                ):
                    with self.assertRaisesRegex(psycopg.errors.RaiseException, "planning_item_revisions_append_only"):
                        owner_conn.execute(mut_stmt, (item["id"],))
                    owner_conn.rollback()
        finally:
            with psycopg.connect(DSN, autocommit=True) as admin_conn:
                admin_conn.execute(f"REVOKE ALL ON ALL TABLES IN SCHEMA public FROM {role_name}")
                admin_conn.execute(f"REVOKE ALL ON SCHEMA public FROM {role_name}")
                admin_conn.execute(f"DROP ROLE IF EXISTS {role_name}")


if __name__ == "__main__":
    unittest.main()

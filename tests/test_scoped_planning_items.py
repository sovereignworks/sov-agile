"""Real PG17 + HTTP + MCP integration tests for Option A scoped planning items."""
import http.client
import json
import os
import threading
import unittest
from uuid import uuid4

import psycopg

from sov_agile import db, migrator, server
from sov_agile.cli import DEFAULT_MIGRATIONS
from sov_agile.server import (
    INBOX_OPS,
    SCOPE_OPS,
    create_server,
    dispatch_authenticated,
    validate_tokens,
)
from sov_agile.store import AgileStore

DSN = os.environ.get("SOV_AGILE_TEST_DSN")
RUNTIME_DSN = os.environ.get("SOV_AGILE_RUNTIME_DSN")


class TestPlannerTokenValidationUnit(unittest.TestCase):
    def test_planner_scope_requires_explicit_non_wildcard_allowed_programs(self):
        self.assertIn("architect_planner", SCOPE_OPS)
        for bad in (
            {"tok": {"principal": "arch", "scope": "architect_planner"}},
            {"tok": {"principal": "arch", "scope": "architect_planner", "allowed_programs": []}},
            {"tok": {"principal": "arch", "scope": "architect_planner", "allowed_programs": ["*"]}},
            {"tok": {"principal": "arch", "scope": "architect_planner", "allowed_programs": ["sovworks"]}},
            {"tok": {"principal": "arch", "scope": "architect_planner", "allowed_programs": ["SOVWORKS", "*"]}},
            {"tok": {"principal": "arch", "scope": "architect_planner", "allowed_programs": "SOVWORKS"}},
            {"tok": {"principal": "rd", "scope": "reader", "allowed_programs": []}},
            {"tok": {"principal": "rd", "scope": "reader", "allowed_programs": ["*"]}},
        ):
            with self.assertRaises(ValueError, msg=str(bad)):
                validate_tokens(bad)

        creds = validate_tokens({
            "tok": {"principal": "sovworks_architect", "scope": "architect_planner", "allowed_programs": ["SOVWORKS"]},
        })
        self.assertEqual(creds[0][1], ("sovworks_architect", "architect_planner", frozenset({"SOVWORKS"})))

    def test_existing_roles_do_not_receive_planning_ops_by_accident(self):
        planning_ops = getattr(server, "PLANNING_OPS", None)
        self.assertIsNotNone(planning_ops)
        self.assertIn("architect_planner", SCOPE_OPS)
        self.assertEqual(SCOPE_OPS["architect_planner"], INBOX_OPS | planning_ops)
        for existing in ("inbox_only", "reader", "factory", "po"):
            self.assertFalse(SCOPE_OPS[existing] & planning_ops, existing)


@unittest.skipUnless(DSN, "SOV_AGILE_TEST_DSN is not set")
class TestScopedPlanningItemsPg17(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with db.connect(DSN) as conn:
            has_table = conn.execute("SELECT to_regclass('public.schema_migrations') AS reg").fetchone()["reg"]
            if not has_table:
                migrator.migrate(conn, DEFAULT_MIGRATIONS)
            else:
                ver = conn.execute("SELECT COALESCE(MAX(version), 0) AS ver FROM schema_migrations").fetchone()["ver"]
                if ver < len(list(DEFAULT_MIGRATIONS.glob("*.sql"))):
                    migrator.migrate(conn, DEFAULT_MIGRATIONS)

    def setUp(self):
        sfx = uuid4().hex[:8]
        self.sfx = sfx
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

    def test_crud_idempotency_conflicts_versioned_history_supersession_search_and_opaque_refs(self):
        self._start_server()
        # 1. Create with opaque related_refs (never dereferenced, even if referencing other/nonexistent programs)
        create_args = {
            "program_code": self.prog,
            "kind": "decision",
            "title": "SOV-Graphs deterministic harness over DBOS",
            "body": "Keep flow control in deterministic DBOS code; LLMs return typed judgments only.",
            "rationale": "Eliminates open-ended interactive session waits.",
            "status": "draft",
            "idempotency_key": "sov-graphs-harness-v1",
            "related_refs": ["PUBLISHING:2d72ba8f", "IDEA_VAULT:1f0940e7", "NONEXISTENT:0000"],
        }
        st, out = self._rpc(self.arch_tok, "create_planning_item", create_args)
        self.assertEqual(st, 200, out)
        item = out["result"]
        self.assertEqual(item["program_code"], self.prog)
        self.assertEqual(item["kind"], "decision")
        self.assertEqual(item["status"], "draft")
        self.assertEqual(item["version"], 1)
        self.assertEqual(item["created_by"], self.arch)
        self.assertEqual(item["updated_by"], self.arch)
        self.assertEqual(item["related_refs"], ["PUBLISHING:2d72ba8f", "IDEA_VAULT:1f0940e7", "NONEXISTENT:0000"])
        self.assertNotIn("search_tsv", item)

        # 2. Safe idempotent retry returns exact same record; conflicting payload on same key fails closed (400)
        st_retry, out_retry = self._rpc(self.arch_tok, "create_planning_item", create_args)
        self.assertEqual(st_retry, 200)
        self.assertEqual(out_retry["result"]["id"], item["id"])
        self.assertEqual(out_retry["result"]["version"], 1)

        st_conf, _ = self._rpc(self.arch_tok, "create_planning_item", {**create_args, "title": "Mutated title"})
        self.assertEqual(st_conf, 400)

        # 3. Exact readback + optimistic versioned edit + stale version conflict
        st_upd, out_upd = self._rpc(self.arch_tok, "update_planning_item", {
            "program_code": self.prog,
            "item_id": item["id"],
            "expected_version": 1,
            "status": "active",
            "change_note": "Promote after review",
        })
        self.assertEqual(st_upd, 200, out_upd)
        self.assertEqual(out_upd["result"]["version"], 2)
        self.assertEqual(out_upd["result"]["status"], "active")

        st_stale, _ = self._rpc(self.arch_tok, "update_planning_item", {
            "program_code": self.prog,
            "item_id": item["id"],
            "expected_version": 1,
            "title": "Stale overwrite",
        })
        self.assertEqual(st_stale, 400)

        st_get, out_get = self._rpc(self.arch_tok, "get_planning_item", {
            "program_code": self.prog, "item_id": item["id"], "include_history": True,
        })
        self.assertEqual(st_get, 200)
        self.assertEqual([r["version"] for r in out_get["result"]["revisions"]], [1, 2])
        self.assertEqual(out_get["result"]["revisions"][1]["change_note"], "Promote after review")
        self.assertEqual(out_get["result"]["revisions"][1]["actor_id"], self.arch)

        # 4. Supersession within same program; cross-program & self supersession rejected
        st_b, out_b = self._rpc(self.arch_tok, "create_planning_item", {
            "program_code": self.prog,
            "kind": "plan",
            "title": "Publishing decomposition roadmap",
            "body": "Reconciles 13-track legacy split with sov-cover and sov-pub-kit.",
            "idempotency_key": "pub-decomp-v1",
        })
        self.assertEqual(st_b, 200)
        item_b = out_b["result"]

        st_self, _ = self._rpc(self.arch_tok, "update_planning_item", {
            "program_code": self.prog, "item_id": item["id"], "expected_version": 2, "superseded_by": item["id"],
        })
        self.assertEqual(st_self, 400)

        st_sup, out_sup = self._rpc(self.arch_tok, "update_planning_item", {
            "program_code": self.prog, "item_id": item["id"], "expected_version": 2, "superseded_by": item_b["id"],
        })
        self.assertEqual(st_sup, 200)
        self.assertEqual(out_sup["result"]["status"], "superseded")
        self.assertEqual(out_sup["result"]["superseded_by"], item_b["id"])

        # 5. Bounded FTS search & strict limit validation
        st_list, out_list = self._rpc(self.arch_tok, "list_planning_items", {
            "program_code": self.prog, "search_text": "deterministic DBOS", "limit": 10,
        })
        self.assertEqual(st_list, 200)
        self.assertEqual([r["id"] for r in out_list["result"]], [item["id"]])
        self.assertEqual(self._rpc(self.arch_tok, "list_planning_items", {"program_code": self.prog, "limit": 0})[0], 400)
        self.assertEqual(self._rpc(self.arch_tok, "list_planning_items", {"program_code": self.prog, "limit": 101})[0], 400)

        # 6. Strictly separate from executable stories and non-authorizing
        self.assertEqual(self.store.query_backlog(program_code=self.prog), [])
        st_apr, _ = self._rpc(self.mark_tok, "sign_approval", {
            "program_code": self.prog, "artifact_kind": "planning_item", "artifact_id": item["id"], "verbatim_quote": "yes",
        })
        self.assertEqual(st_apr, 400)

    def test_scope_isolation_mcp_parity_inbox_preservation_and_zero_accidental_role_visibility(self):
        self._start_server()
        # Seed a planning item in the private OTHER program via human token
        st_priv, out_priv = self._rpc(self.mark_tok, "create_planning_item", {
            "program_code": self.other_prog, "kind": "idea", "title": "Private secret",
            "body": "Must never be visible to architect_planner.", "idempotency_key": "priv-1",
        })
        self.assertEqual(st_priv, 200)
        priv_id = out_priv["result"]["id"]

        # 1. MCP tools/list for architect_planner exposes ONLY Inbox + Planning (8 tools), 0 skills/resources
        st_tl, tl = self._mcp(self.arch_tok, "tools/list")
        self.assertEqual(st_tl, 200)
        self.assertEqual({t["name"] for t in tl["result"]["tools"]}, INBOX_OPS | server.PLANNING_OPS)
        self.assertEqual(self._mcp(self.arch_tok, "prompts/list")[1]["result"]["prompts"], [])
        self.assertEqual(self._mcp(self.arch_tok, "resources/list")[1]["result"]["resources"], [])
        self.assertEqual(self._mcp(self.arch_tok, "prompts/get", {"name": "architecture"})[0], 403)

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

        # 5. Inbox preserved for architect_planner (post + list + reply)
        st_h, out_h = self._mcp(self.arch_tok, "tools/call", {
            "name": "post_handoff",
            "arguments": {"recipient": self.mark, "topic": "Planning ready", "body": "Check SOVWORKS item."},
        })
        self.assertEqual(st_h, 200)
        self.assertFalse(out_h["result"]["isError"])

        # 6. Zero accidental visibility for existing non-admin/non-human scopes (inbox_only, reader, factory, po)
        for label, tok in (("inbox_only", self.inbox_tok), ("reader", self.reader_tok), ("factory", self.factory_tok), ("po", self.po_tok)):
            self.assertEqual(self._rpc(tok, "list_planning_items", {"program_code": self.prog})[0], 403, label)
            self.assertEqual(self._rpc(tok, "create_planning_item", {
                "program_code": self.prog, "kind": "idea", "title": "X", "body": "Y", "idempotency_key": f"no-{label}",
            })[0], 403, label)

        # 7. Admin & Human can inspect planning items cleanly
        self.assertEqual(self._rpc(self.neon_tok, "list_planning_items", {"program_code": self.prog})[0], 200)
        self.assertEqual(self._rpc(self.mark_tok, "get_planning_item", {"program_code": self.other_prog, "item_id": priv_id})[0], 200)

    def test_least_privilege_non_owner_runtime_role_and_append_only_revisions(self):
        self.assertTrue(hasattr(AgileStore, "create_planning_item"))
        # 1. Provision a dedicated non-owner least-privilege PG17 role matching exact rollout grants:
        #    planning_items: SELECT, INSERT, UPDATE (no DELETE/TRUNCATE/DDL)
        #    planning_item_revisions: SELECT, INSERT only (no UPDATE/DELETE/TRUNCATE/DDL)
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
                self.prog,
                "plan",
                "Runtime least-privilege test",
                "Verified under non-owner least-privilege role.",
                "rt-least-priv-1",
                rationale="Revisions must allow SELECT and INSERT only.",
                actor_id=self.arch,
            )
            updated = lp_store.update_planning_item(
                self.prog,
                item["id"],
                1,
                status="active",
                change_note="Promoted by least-privilege role",
                actor_id=self.arch,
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

            # 2. Also verify ambient SOV_AGILE_RUNTIME_DSN (when provided) runs all 4 ops and cannot mutate revisions or run DDL
            if RUNTIME_DSN:
                rt_store = AgileStore(RUNTIME_DSN)
                rt_item = rt_store.create_planning_item(
                    self.prog,
                    "idea",
                    "Ambient runtime check",
                    "Verified under SOV_AGILE_RUNTIME_DSN.",
                    "rt-ambient-1",
                    actor_id=self.arch,
                )
                self.assertEqual(rt_store.get_planning_item(self.prog, rt_item["id"])["version"], 1)
                with psycopg.connect(RUNTIME_DSN) as rt_conn:
                    for sql_stmt in (
                        "UPDATE planning_item_revisions SET title = 'tamper' WHERE item_id = %s",
                        "DELETE FROM planning_item_revisions WHERE item_id = %s",
                    ):
                        with self.assertRaises(
                            (psycopg.errors.InsufficientPrivilege, psycopg.errors.RaiseException),
                            msg=sql_stmt,
                        ):
                            rt_conn.execute(sql_stmt, (rt_item["id"],))
                        rt_conn.rollback()
                    for ddl_stmt in (
                        "TRUNCATE planning_item_revisions",
                        "CREATE TABLE evil_ambient_ddl (x INT)",
                    ):
                        with self.assertRaises(psycopg.errors.InsufficientPrivilege, msg=ddl_stmt):
                            rt_conn.execute(ddl_stmt)
                        rt_conn.rollback()

            # 3. Defense-in-depth: even the table owner cannot UPDATE or DELETE planning_item_revisions (append-only trigger)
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

    def test_supersession_invariants_cycles_and_reopen_clearing(self):
        self._start_server()
        # 1. Creating an item already in 'superseded' status without a target is rejected
        st, _ = self._rpc(self.arch_tok, "create_planning_item", {
            "program_code": self.prog,
            "kind": "plan",
            "title": "Bad initial superseded",
            "body": "Cannot start superseded without target.",
            "status": "superseded",
            "idempotency_key": "sup-bad-init",
        })
        self.assertEqual(st, 400)

        # Create 3 items in self.prog (A, B, C) and 1 item in self.other_prog (X)
        ids = {}
        for label in ("A", "B", "C"):
            st, body = self._rpc(self.arch_tok, "create_planning_item", {
                "program_code": self.prog,
                "kind": "plan",
                "title": f"Plan {label}",
                "body": f"Body for {label}",
                "idempotency_key": f"sup-node-{label}",
            })
            self.assertEqual(st, 200)
            ids[label] = body["result"]["id"]
        st, other_body = self._rpc(self.neon_tok, "create_planning_item", {
            "program_code": self.other_prog,
            "kind": "plan",
            "title": "Other program plan X",
            "body": "Must not be usable as supersession target across programs.",
            "idempotency_key": "sup-node-X",
        })
        self.assertEqual(st, 200)
        other_id = other_body["result"]["id"]

        # 2. Updating status='superseded' without superseded_by is rejected
        st, _ = self._rpc(self.arch_tok, "update_planning_item", {
            "program_code": self.prog,
            "item_id": ids["A"],
            "expected_version": 1,
            "status": "superseded",
        })
        self.assertEqual(st, 400)

        # 3. Direct self-supersession (A -> A), cross-program target (A -> X), and conflicting status+target are rejected
        for bad_args in (
            {"superseded_by": ids["A"]},
            {"superseded_by": other_id},
            {"superseded_by": ids["B"], "status": "active"},
        ):
            st, _ = self._rpc(self.arch_tok, "update_planning_item", {
                "program_code": self.prog,
                "item_id": ids["A"],
                "expected_version": 1,
                **bad_args,
            })
            self.assertEqual(st, 400, bad_args)

        # 4. Valid chain A -> B succeeds; 2-node cycle B -> A is rejected
        st, body = self._rpc(self.arch_tok, "update_planning_item", {
            "program_code": self.prog,
            "item_id": ids["A"],
            "expected_version": 1,
            "superseded_by": ids["B"],
            "change_note": "A superseded by B",
        })
        self.assertEqual(st, 200)
        self.assertEqual(body["result"]["status"], "superseded")
        self.assertEqual(body["result"]["superseded_by"], ids["B"])

        st, _ = self._rpc(self.arch_tok, "update_planning_item", {
            "program_code": self.prog,
            "item_id": ids["B"],
            "expected_version": 1,
            "superseded_by": ids["A"],
        })
        self.assertEqual(st, 400)

        # 5. Extend chain B -> C succeeds; 3-node cycle C -> A is rejected
        st, _ = self._rpc(self.arch_tok, "update_planning_item", {
            "program_code": self.prog,
            "item_id": ids["B"],
            "expected_version": 1,
            "superseded_by": ids["C"],
            "change_note": "B superseded by C",
        })
        self.assertEqual(st, 200)

        st, _ = self._rpc(self.arch_tok, "update_planning_item", {
            "program_code": self.prog,
            "item_id": ids["C"],
            "expected_version": 1,
            "superseded_by": ids["A"],
        })
        self.assertEqual(st, 400)

        # 6. Transitioning A out of 'superseded' clears superseded_by while preserving revision history
        st, reopened = self._rpc(self.arch_tok, "update_planning_item", {
            "program_code": self.prog,
            "item_id": ids["A"],
            "expected_version": 2,
            "status": "active",
            "change_note": "Reopened A",
        })
        self.assertEqual(st, 200)
        self.assertEqual(reopened["result"]["status"], "active")
        self.assertIsNone(reopened["result"]["superseded_by"])
        st, hist = self._rpc(self.arch_tok, "get_planning_item", {
            "program_code": self.prog,
            "item_id": ids["A"],
            "include_history": True,
        })
        self.assertEqual(st, 200)
        self.assertEqual(
            [(r["version"], r["status"], r["superseded_by"]) for r in hist["result"]["revisions"]],
            [(1, "draft", None), (2, "superseded", ids["B"]), (3, "active", None)],
        )

        # Once edge A -> B is cleared, C -> A is acyclic and succeeds
        st, c_sup = self._rpc(self.arch_tok, "update_planning_item", {
            "program_code": self.prog,
            "item_id": ids["C"],
            "expected_version": 1,
            "superseded_by": ids["A"],
        })
        self.assertEqual(st, 200)
        self.assertEqual(c_sup["result"]["superseded_by"], ids["A"])

        # 7. DB-level CHECK constraints enforce (status='superseded') <=> (superseded_by IS NOT NULL)
        with psycopg.connect(DSN) as conn:
            with self.assertRaises(psycopg.errors.CheckViolation):
                conn.execute("UPDATE planning_items SET status = 'superseded', superseded_by = NULL WHERE id = %s", (ids["A"],))
            conn.rollback()
            with self.assertRaises(psycopg.errors.CheckViolation):
                conn.execute("UPDATE planning_items SET status = 'active', superseded_by = %s WHERE id = %s", (ids["B"], ids["A"]))
            conn.rollback()


if __name__ == "__main__":
    unittest.main()

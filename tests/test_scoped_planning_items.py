"""Real PG17 + HTTP + MCP integration tests for Option A scoped planning items."""
import http.client
import json
import os
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import psycopg

from sov_agile import db, migrator, server
from sov_agile.cli import DEFAULT_MIGRATIONS
from sov_agile.server import (
    INBOX_OPS,
    SCOPE_OPS,
    create_server,
    validate_tokens,
)
from sov_agile.store import AgileStore

DSN = os.environ.get("SOV_AGILE_TEST_DSN")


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
            ver = (
                conn.execute("SELECT COALESCE(MAX(version), 0) AS ver FROM schema_migrations").fetchone()["ver"]
                if has_table
                else 0
            )
            conn.commit()
            if not has_table or ver < len(list(DEFAULT_MIGRATIONS.glob("*.sql"))):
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

    def test_concurrent_supersessions_no_deadlock_and_consistent_history_readback(self):
        self.assertTrue(hasattr(self.store, "create_planning_item"))
        # 1. Concurrent valid supersessions A->B and B->C must serialize without DeadlockDetected
        for rnd in range(6):
            a = self.store.create_planning_item(self.prog, "plan", f"A{rnd}", "Body A", f"cc-a-{rnd}", actor_id=self.arch)["id"]
            b = self.store.create_planning_item(self.prog, "plan", f"B{rnd}", "Body B", f"cc-b-{rnd}", actor_id=self.arch)["id"]
            c = self.store.create_planning_item(self.prog, "plan", f"C{rnd}", "Body C", f"cc-c-{rnd}", actor_id=self.arch)["id"]
            barrier = threading.Barrier(2)

            def _run(src, dst, bar=barrier):
                s = AgileStore(DSN)
                bar.wait(timeout=5)
                return s.update_planning_item(self.prog, src, 1, superseded_by=dst, actor_id=self.arch)

            with ThreadPoolExecutor(max_workers=2) as pool:
                f1 = pool.submit(_run, a, b)
                f2 = pool.submit(_run, b, c)
                self.assertEqual(f1.result(timeout=15)["superseded_by"], b)
                self.assertEqual(f2.result(timeout=15)["superseded_by"], c)
            self.assertEqual(self.store.get_planning_item(self.prog, a)["superseded_by"], b)
            self.assertEqual(self.store.get_planning_item(self.prog, b)["superseded_by"], c)

        # 2. Reading get_planning_item(include_history=True) must never return revisions newer than item['version']
        item = self.store.create_planning_item(
            self.prog, "plan", "Snapshot check", "V1 body", "snap-1", actor_id=self.arch,
        )
        orig_one = self.store._one
        injected = {"done": False}

        def _one_with_mid_update(sql, params=()):
            res = orig_one(sql, params)
            if not injected["done"] and "FROM planning_items WHERE id = %s" in sql:
                injected["done"] = True
                AgileStore(DSN).update_planning_item(
                    self.prog, item["id"], 1, title="V2 title", change_note="concurrent write", actor_id=self.arch,
                )
            return res

        self.store._one = _one_with_mid_update
        try:
            snap = self.store.get_planning_item(self.prog, item["id"], include_history=True)
        finally:
            self.store._one = orig_one
        self.assertTrue(injected["done"])
        self.assertEqual(snap["version"], 1)
        self.assertEqual([r["version"] for r in snap["revisions"]], [1])
        latest = self.store.get_planning_item(self.prog, item["id"], include_history=True)
        self.assertEqual(latest["version"], 2)
        self.assertEqual([r["version"] for r in latest["revisions"]], [1, 2])


if __name__ == "__main__":
    unittest.main()

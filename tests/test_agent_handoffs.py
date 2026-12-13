"""Real PG17 + HTTP + MCP integration tests for Shared Agent Handoff Inbox."""
import http.client
import json
import os
import threading
import unittest
from uuid import uuid4

from sov_agile import db, migrator
from sov_agile.cli import DEFAULT_MIGRATIONS
from sov_agile.server import SCOPE_OPS, create_server
from sov_agile.store import AgileStore

DSN = os.environ.get("SOV_AGILE_TEST_DSN")


@unittest.skipUnless(DSN, "SOV_AGILE_TEST_DSN is not set")
class TestAgentHandoffs(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with db.connect(DSN) as conn:
            row = conn.execute("SELECT to_regclass('public.principals') AS reg").fetchone()
            conn.commit()
            has_principals = bool(row and row["reg"])
            if not has_principals or (DEFAULT_MIGRATIONS / "0002_agent_handoffs.sql").is_file():
                migrator.migrate(conn, DEFAULT_MIGRATIONS)

    def setUp(self):
        sfx = uuid4().hex[:8]
        self.sfx = sfx
        self.mark = f"mark-{sfx}"
        self.neon = f"neon-{sfx}"
        self.helm = f"Helm-{sfx}"
        self.other = f"other-{sfx}"
        self.po = f"po-{sfx}"
        self.tokens = {
            f"tok-mark-{sfx}": {"principal": self.mark, "scope": "human"},
            f"tok-neon-{sfx}": {"principal": self.neon, "scope": "factory"},
            f"tok-helm-{sfx}": {"principal": self.helm, "scope": "factory"},
            f"tok-other-{sfx}": {"principal": self.other, "scope": "factory"},
            f"tok-po-{sfx}": {"principal": self.po, "scope": "po"},
        }
        (
            self.mark_tok,
            self.neon_tok,
            self.helm_tok,
            self.other_tok,
            self.po_tok,
        ) = self.tokens.keys()
        store = AgileStore(DSN)
        store.upsert_principal(self.mark, "human", "Mark")
        store.upsert_principal(self.neon, "agent", "Neon", model_family="google")
        store.upsert_principal(self.helm, "agent", "Helm", model_family="anthropic")
        store.upsert_principal(self.other, "agent", "Other", model_family="openai")
        store.upsert_principal(self.po, "po", "PO", model_family="openai")
        self.srv = create_server(store, self.tokens, host="127.0.0.1", port=0)
        self.port = self.srv.server_address[1]
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.addCleanup(self.srv.server_close)
        self.addCleanup(self.srv.shutdown)

    def _mcp_call(self, token, name, arguments):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        payload = json.dumps({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        }).encode("utf-8")
        try:
            conn.request("POST", "/mcp", body=payload, headers=headers)
            resp = conn.getresponse()
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw)
        finally:
            conn.close()

    def test_handoff_post_isolation_reply_and_spoofing_rejection(self):
        ref_id = f"filmstudio-glb-check-{self.sfx}"
        # 1. Neon posts a private handoff to mixed-case Helm with unique ref_id
        st, body = self._mcp_call(self.neon_tok, "post_handoff", {
            "recipient": self.helm,
            "topic": "Provision filmstudio caller",
            "body": "Please confirm Bombadil runner path and secret delivery.",
            "ref_id": ref_id,
            "needs_human_approval": True,
        })
        self.assertEqual(st, 200)
        self.assertIn("result", body, f"expected MCP result, got {body}")
        self.assertFalse(body["result"].get("isError"), f"MCP tool error: {body}")
        res = json.loads(body["result"]["content"][0]["text"])
        self.assertTrue(res["ok"])
        handoff = res["result"]
        self.assertEqual(handoff["sender_id"], self.neon)
        self.assertEqual(handoff["recipient"], self.helm)
        self.assertEqual(handoff["status"], "open")
        self.assertTrue(handoff["needs_human_approval"])

        # 2. Spoofing sender_id is strictly rejected (403)
        st, _ = self._mcp_call(self.other_tok, "post_handoff", {
            "recipient": self.helm,
            "topic": "Spoof attempt",
            "body": "Should fail.",
            "sender_id": self.neon,
        })
        self.assertEqual(st, 403)

        # 3. Mixed-case Helm sees its handoff; Other and non-human PO cannot snoop it
        st, body = self._mcp_call(self.helm_tok, "list_handoffs", {
            "ref_id": ref_id,
            "status": "open",
        })
        self.assertEqual(st, 200)
        helm_rows = json.loads(body["result"]["content"][0]["text"])["result"]
        self.assertEqual([r["id"] for r in helm_rows], [handoff["id"]])

        for non_party_tok in (self.other_tok, self.po_tok):
            st, body = self._mcp_call(non_party_tok, "list_handoffs", {
                "ref_id": ref_id,
            })
            self.assertEqual(st, 200)
            rows = json.loads(body["result"]["content"][0]["text"])["result"]
            self.assertEqual(rows, [])

        # 4. Human Mark sees all handoffs cleanly
        st, body = self._mcp_call(self.mark_tok, "list_handoffs", {
            "ref_id": ref_id,
        })
        self.assertEqual(st, 200)
        mark_rows = json.loads(body["result"]["content"][0]["text"])["result"]
        self.assertEqual(len(mark_rows), 1)

        # 5. Other cannot reply to or close Helm's handoff (403)
        st, _ = self._mcp_call(self.other_tok, "reply_handoff", {
            "handoff_id": handoff["id"],
            "reply_text": "Unauthorized hijack",
            "status": "closed",
        })
        self.assertEqual(st, 403)

        # 6. Helm replies cleanly; Neon sees the reply in its sent/inbox view
        st, body = self._mcp_call(self.helm_tok, "reply_handoff", {
            "handoff_id": handoff["id"],
            "reply_text": "Approved Bombadil runner; token delivered.",
            "status": "replied",
        })
        self.assertEqual(st, 200)
        replied = json.loads(body["result"]["content"][0]["text"])["result"]
        self.assertEqual(replied["status"], "replied")
        self.assertEqual(replied["replied_by"], self.helm)
        self.assertIn("token delivered", replied["reply_text"])

        # 7. Broadcast handoff to 'all' is visible to Other
        st, body = self._mcp_call(self.neon_tok, "post_handoff", {
            "recipient": "all",
            "topic": "Fleet notice",
            "body": "Shared inbox live.",
            "ref_id": f"bcast-{self.neon}",
        })
        self.assertEqual(st, 200)
        st, body = self._mcp_call(self.other_tok, "list_handoffs", {
            "ref_id": f"bcast-{self.neon}",
        })
        self.assertEqual(st, 200)
        brows = json.loads(body["result"]["content"][0]["text"])["result"]
        self.assertEqual(len(brows), 1)

        # 8. Unauthenticated callers cannot enumerate handoffs over /mcp or /v1/rpc (403)
        unauth_srv = create_server(
            AgileStore(DSN), {}, host="127.0.0.1", port=0, allow_unauthenticated=True
        )
        uport = unauth_srv.server_address[1]
        threading.Thread(target=unauth_srv.serve_forever, daemon=True).start()
        self.addCleanup(unauth_srv.server_close)
        self.addCleanup(unauth_srv.shutdown)

        for path, payload in (
            (
                "/mcp",
                {
                    "jsonrpc": "2.0",
                    "id": 9,
                    "method": "tools/call",
                    "params": {"name": "list_handoffs", "arguments": {}},
                },
            ),
            (
                "/v1/rpc",
                {"schema_version": 1, "op": "list_handoffs", "args": {}},
            ),
        ):
            conn = http.client.HTTPConnection("127.0.0.1", uport, timeout=10)
            try:
                conn.request(
                    "POST",
                    path,
                    body=json.dumps(payload).encode("utf-8"),
                    headers={"Content-Type": "application/json", "Accept": "application/json"},
                )
                resp = conn.getresponse()
                resp.read()
                self.assertEqual(resp.status, 403, f"unauthenticated {path} list_handoffs must 403")
            finally:
                conn.close()

    def _mcp_raw(self, token, method, params=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        payload = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}}).encode("utf-8")
        try:
            conn.request("POST", "/mcp", body=payload, headers=headers)
            resp = conn.getresponse()
            return resp.status, json.loads(resp.read().decode("utf-8"))
        finally:
            conn.close()

    def _rpc_call(self, token, op, args=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
        payload = json.dumps({"schema_version": 1, "op": op, "args": args or {}}).encode("utf-8")
        try:
            conn.request("POST", "/v1/rpc", body=payload, headers=headers)
            resp = conn.getresponse()
            return resp.status, json.loads(resp.read().decode("utf-8"))
        finally:
            conn.close()

    def test_inbox_only_scope_isolation(self):
        self.assertIn("inbox_only", SCOPE_OPS)
        arch = f"arch-{self.sfx}"
        arch_tok = f"tok-arch-{self.sfx}"
        store = AgileStore(DSN)
        store.upsert_principal(arch, "agent", "Architect", model_family="openai")
        srv = create_server(
            store,
            {**self.tokens, arch_tok: {"principal": arch, "scope": "inbox_only"}},
            host="127.0.0.1",
            port=0,
        )
        orig_port = self.port
        self.port = srv.server_address[1]
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        self.addCleanup(setattr, self, "port", orig_port)
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)

        # 1. MCP catalog exposes ONLY the 4 inbox tools and 0 skills/resources
        st, body = self._mcp_raw(arch_tok, "tools/list")
        self.assertEqual(st, 200)
        tool_names = {t["name"] for t in body["result"]["tools"]}
        self.assertEqual(tool_names, {"list_handoffs", "list_handoff_changes", "post_handoff", "reply_handoff"})
        st, prompts = self._mcp_raw(arch_tok, "prompts/list")
        self.assertEqual(st, 200)
        self.assertEqual(prompts["result"]["prompts"], [])
        st, _ = self._mcp_raw(arch_tok, "prompts/get", {"name": "review"})
        self.assertEqual(st, 403)

        # 2. All non-inbox read/write/approval ops fail closed (403) on /mcp and /v1/rpc
        forbidden = (
            ("list_programs", {}),
            ("query_backlog", {"program_code": "CANARY"}),
            ("list_sprints", {"program_code": "CANARY"}),
            ("po_recall", {"program_code": "CANARY"}),
            ("create_story", {"program_code": "CANARY", "title": "x", "body": "y"}),
            ("transition_story", {"story_id": "0" * 32, "new_status": "ready"}),
            ("sign_approval", {"program_code": "CANARY", "artifact_kind": "sprint", "artifact_id": "x", "artifact_sha256": "0" * 64}),
        )
        for op, args in forbidden:
            st_m, _ = self._mcp_call(arch_tok, op, args)
            self.assertEqual(st_m, 403, f"inbox_only /mcp {op} must 403")
            st_r, _ = self._rpc_call(arch_tok, op, args)
            self.assertEqual(st_r, 403, f"inbox_only /v1/rpc {op} must 403")

        # 3. Own inbox send, list, change-feed, and reply work; unrelated handoffs stay invisible
        st, _ = self._mcp_call(self.neon_tok, "post_handoff", {
            "recipient": self.helm, "topic": "Private", "body": "Not for arch", "ref_id": f"priv-{self.sfx}",
        })
        self.assertEqual(st, 200)
        st, body = self._mcp_call(self.neon_tok, "post_handoff", {
            "recipient": arch, "topic": "Review", "body": "Ready", "ref_id": f"arch-{self.sfx}",
        })
        self.assertEqual(st, 200)
        hid = json.loads(body["result"]["content"][0]["text"])["result"]["id"]

        st, body = self._mcp_call(arch_tok, "list_handoffs", {"ref_id": f"priv-{self.sfx}"})
        self.assertEqual(st, 200)
        self.assertEqual(json.loads(body["result"]["content"][0]["text"])["result"], [])

        st, body = self._mcp_call(arch_tok, "list_handoff_changes", {})
        self.assertEqual(st, 200)
        items = json.loads(body["result"]["content"][0]["text"])["result"]["items"]
        self.assertTrue(any(it["id"] == hid for it in items))
        self.assertFalse(any(it.get("ref_id") == f"priv-{self.sfx}" for it in items))

        st, body = self._mcp_call(arch_tok, "reply_handoff", {
            "handoff_id": hid, "reply_text": "Reviewed.", "status": "replied",
        })
        self.assertEqual(st, 200)
        self.assertEqual(json.loads(body["result"]["content"][0]["text"])["result"]["replied_by"], arch)

        st, body = self._mcp_call(arch_tok, "post_handoff", {
            "recipient": self.neon, "topic": "Note", "body": "Scoped note", "ref_id": f"arch-{self.sfx}",
        })
        self.assertEqual(st, 200)
        self.assertEqual(json.loads(body["result"]["content"][0]["text"])["result"]["sender_id"], arch)

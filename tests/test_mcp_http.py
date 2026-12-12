"""Real PG17 + HTTP integration tests for role-scoped /mcp JSON-RPC endpoint."""
import http.client
import json
import os
import threading
import unittest
from uuid import uuid4

import psycopg

from sov_agile import db, migrator
from sov_agile.cli import DEFAULT_MIGRATIONS
from sov_agile.server import OPERATIONS, READ_OPS, SCOPE_OPS, create_server
from sov_agile.store import AgileStore

DSN = os.environ.get("SOV_AGILE_TEST_DSN")


@unittest.skipUnless(DSN, "SOV_AGILE_TEST_DSN is not set")
class TestMcpHttpEndpoint(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with db.connect(DSN) as conn:
            migrator.migrate(conn, DEFAULT_MIGRATIONS)

    def setUp(self):
        sfx = uuid4().hex[:8]
        self.mark = f"mark-{sfx}"
        self.po = f"po-{sfx}"
        self.factory = f"factory-{sfx}"
        self.reader = f"reader-{sfx}"
        self.tokens = {
            f"tok-mark-{sfx}": {"principal": self.mark, "scope": "human"},
            f"tok-po-{sfx}": {"principal": self.po, "scope": "po"},
            f"tok-factory-{sfx}": {"principal": self.factory, "scope": "factory"},
            f"tok-reader-{sfx}": {"principal": self.reader, "scope": "reader"},
        }
        self.mark_tok, self.po_tok, self.factory_tok, self.reader_tok = self.tokens.keys()
        store = AgileStore(DSN)
        store.upsert_principal(self.mark, "human", "Mark")
        store.upsert_principal(self.po, "po", "PO", model_family="google")
        store.upsert_principal(self.factory, "agent", "Factory", model_family="openai")
        store.upsert_principal(self.reader, "service", "Council")
        self.program = f"PRG-{sfx}"
        store.upsert_program(self.program, f"Program {sfx}", owner_principal_id=self.po)
        self.vision = store.create_vision(self.program, "Vision 1", "Ship products", authored_by=self.po)
        self.story = store.create_story(
            self.program, self.vision["id"], "Story 1", "Real MCP proof",
            accountable_po_id=self.po, actor_id=self.po,
        )
        self.story_sha = store.artifact_content_sha256("story", self.story["id"])
        self.srv = create_server(store, self.tokens, host="127.0.0.1", port=0)
        self.port = self.srv.server_address[1]
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.addCleanup(self.srv.server_close)
        self.addCleanup(self.srv.shutdown)

    def _raw(self, method, path, token=None, body=None):
        headers = {}
        if token is not None:
            headers["Authorization"] = "Bearer " + token
        if body is not None:
            headers["Content-Type"] = "application/json"
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            conn.request(method, path, body=body, headers=headers)
            resp = conn.getresponse()
            raw = resp.read().decode("utf-8")
            return resp.status, dict(resp.getheaders()), (json.loads(raw) if raw else None)
        finally:
            conn.close()

    def _mcp(self, token, method, params=None, *, req_id=1, notify=False):
        msg = {"jsonrpc": "2.0", "method": method}
        if not notify:
            msg["id"] = req_id
        if params is not None:
            msg["params"] = params
        return self._raw("POST", "/mcp", token=token, body=json.dumps(msg).encode("utf-8"))

    def _call(self, token, name, arguments=None, req_id=1):
        return self._mcp(token, "tools/call", {"name": name, "arguments": arguments or {}}, req_id=req_id)

    def test_mcp_auth_lifecycle_and_methods(self):
        status, headers, _ = self._raw("POST", "/mcp", token=None, body=b'{"jsonrpc":"2.0","id":1,"method":"ping"}')
        self.assertEqual(status, 401)
        self.assertEqual(headers.get("WWW-Authenticate"), "Bearer")
        status, headers, _ = self._raw("GET", "/mcp", token=self.reader_tok)
        self.assertEqual(status, 405)
        self.assertEqual(headers.get("Allow"), "POST")
        status, _, _ = self._raw("DELETE", "/mcp", token=self.reader_tok)
        self.assertEqual(status, 405)
        status, _, body = self._mcp(self.factory_tok, "initialize", {"protocolVersion": "2025-03-26"})
        self.assertEqual(status, 200)
        self.assertEqual(body["result"]["protocolVersion"], "2025-03-26")
        self.assertEqual(body["result"]["serverInfo"]["name"], "sov-agile")
        status, _, body = self._mcp(self.factory_tok, "notifications/initialized", notify=True)
        self.assertEqual(status, 202)
        self.assertIsNone(body)
        status, _, body = self._mcp(self.factory_tok, "ping", req_id=2)
        self.assertEqual(status, 200)
        self.assertEqual(body["result"], {})
        status, _, body = self._mcp(self.factory_tok, "no/such_method", req_id=3)
        self.assertEqual(status, 200)
        self.assertEqual(body["error"]["code"], -32601)
        status, _, body = self._raw("POST", "/mcp", token=self.factory_tok, body=b"{bad-json")
        self.assertEqual(status, 400)
        self.assertEqual(body["error"]["code"], -32700)

    def test_tools_list_is_role_scoped(self):
        expected = {
            self.reader_tok: set(READ_OPS),
            self.factory_tok: set(SCOPE_OPS["factory"]),
            self.po_tok: set(SCOPE_OPS["po"]),
            self.mark_tok: set(OPERATIONS),
        }
        for tok, want in expected.items():
            status, _, body = self._mcp(tok, "tools/list")
            self.assertEqual(status, 200)
            got = {tool["name"] for tool in body["result"]["tools"]}
            self.assertEqual(got, want)
            self.assertNotIn("upsert_principal", got)
            for tool in body["result"]["tools"]:
                req = set(tool["inputSchema"].get("required", []))
                self.assertNotIn("po_principal_id", req, tool["name"])
                self.assertNotIn("reviewer_id", req, tool["name"])

    def test_factory_allowed_ops_and_403_on_privileged_ops(self):
        status, _, body = self._call(self.factory_tok, "story_history", {"story_id": self.story["id"]})
        self.assertEqual(status, 200)
        self.assertFalse(body["result"]["isError"])
        hist = json.loads(body["result"]["content"][0]["text"])
        self.assertTrue(hist["ok"])
        self.assertGreaterEqual(len(hist["result"]), 1)

        status, _, body = self._call(self.factory_tok, "po_recall", {"program_code": self.program})
        self.assertEqual(status, 200)
        self.assertFalse(body["result"]["isError"])

        status, _, body = self._call(self.factory_tok, "record_evidence", {
            "story_id": self.story["id"], "kind": "test", "passed": True,
            "summary": "mcp unit pass", "exit_code": 0, "artifact_sha256": "a" * 64,
        })
        self.assertEqual(status, 200)
        self.assertFalse(body["result"]["isError"])
        ev_id = json.loads(body["result"]["content"][0]["text"])["result"]["id"]
        with psycopg.connect(DSN) as conn:
            row = conn.execute("SELECT recorded_by FROM evidence WHERE id = %s", (ev_id,)).fetchone()
        self.assertEqual(row[0], self.factory)

        status, _, body = self._call(self.factory_tok, "record_delivery", {
            "story_id": self.story["id"], "repo": "sovereignworks/sov-canary",
            "commit_sha": "b" * 40, "environment": "uat", "status": "verified",
            "evidence_ids": [ev_id],
        })
        self.assertEqual(status, 200)
        self.assertFalse(body["result"]["isError"])
        delivery_id = json.loads(body["result"]["content"][0]["text"])["result"]["id"]

        status, _, body = self._call(self.factory_tok, "record_observation", {
            "delivery_id": delivery_id, "kind": "observation",
            "severity": "info", "summary": "healthy deploy",
        })
        self.assertEqual(status, 200)
        self.assertFalse(body["result"]["isError"])

        status, _, body = self._call(self.factory_tok, "sign_approval", {
            "program_code": self.program, "artifact_kind": "story", "artifact_id": self.story["id"],
            "target_sha256": self.story_sha, "outcome": "approved", "verbatim_quote": "forged",
        })
        self.assertEqual(status, 403)
        self.assertEqual(body["error"]["code"], -32003)

        status, _, body = self._call(self.factory_tok, "create_vision", {
            "program_code": self.program, "title": "Rogue", "body": "Nope",
        })
        self.assertEqual(status, 403)
        self.assertEqual(body["error"]["code"], -32003)

        status, _, body = self._call(self.factory_tok, "record_evidence", {
            "story_id": self.story["id"], "kind": "test", "passed": True,
            "summary": "spoof", "recorded_by": self.mark,
        })
        self.assertEqual(status, 403)

        status, _, body = self._call(self.reader_tok, "list_visions", {"program_code": self.program})
        self.assertEqual(status, 200)
        self.assertFalse(body["result"]["isError"])
        status, _, _ = self._call(self.reader_tok, "record_observation", {
            "delivery_id": delivery_id, "kind": "observation", "severity": "info", "summary": "denied",
        })
        self.assertEqual(status, 403)

        status, _, body = self._call(self.mark_tok, "artifact_content_sha256", {
            "artifact_kind": "story", "artifact_id": self.story["id"],
        })
        self.assertEqual(status, 200)
        fresh_sha = json.loads(body["result"]["content"][0]["text"])["result"]
        status, _, body = self._call(self.mark_tok, "sign_approval", {
            "program_code": self.program, "artifact_kind": "story", "artifact_id": self.story["id"],
            "target_sha256": fresh_sha, "outcome": "approved", "verbatim_quote": "Mark approves",
        })
        self.assertEqual(status, 200)
        self.assertFalse(body["result"]["isError"])
        with psycopg.connect(DSN) as conn:
            cnt = conn.execute("SELECT COUNT(*) FROM approvals WHERE artifact_id = %s", (self.story["id"],)).fetchone()[0]
        self.assertEqual(cnt, 1)

        status, _, body = self._call(self.factory_tok, "story_history", {})
        self.assertEqual(status, 200)
        self.assertTrue(body["result"]["isError"])


    def test_mcp_role_scoped_skills_lint_story_and_sprint_start(self):
        # 1. prompts/list + prompts/get + resources/read are strictly role-scoped
        status, _, body = self._mcp(self.factory_tok, "prompts/list")
        self.assertEqual(status, 200)
        self.assertIn("result", body)
        factory_prompts = {p["name"] for p in body["result"]["prompts"]}
        self.assertEqual(factory_prompts, {"author", "review", "oracle"})

        status, _, body = self._mcp(self.po_tok, "prompts/list")
        self.assertEqual(status, 200)
        po_prompts = {p["name"] for p in body["result"]["prompts"]}
        self.assertIn("vision", po_prompts)
        self.assertIn("sprint_review", po_prompts)

        status, _, body = self._mcp(self.factory_tok, "prompts/get", {"name": "author"})
        self.assertEqual(status, 200)
        self.assertIn("author", body["result"]["messages"][0]["content"]["text"].lower())

        status, _, body = self._mcp(self.factory_tok, "prompts/get", {"name": "vision"})
        self.assertEqual(status, 403)
        self.assertEqual(body["error"]["code"], -32003)

        status, _, body = self._mcp(self.factory_tok, "resources/read", {"uri": "sovworks://skills/vision.md"})
        self.assertEqual(status, 403)
        status, _, body = self._mcp(self.po_tok, "resources/read", {"uri": "sovworks://skills/vision.md"})
        self.assertEqual(status, 200)
        self.assertEqual(body["result"]["contents"][0]["mimeType"], "text/markdown")

        # 2. lint_story rejects vague stories and passes structured SpecKit-lite stories
        status, _, body = self._call(self.po_tok, "lint_story", {"story_id": self.story["id"]})
        self.assertEqual(status, 200)
        lint_bad = json.loads(body["result"]["content"][0]["text"])["result"]
        self.assertFalse(lint_bad["ok"])
        self.assertTrue(any(f.startswith("missing_section:") for f in lint_bad["findings"]))

        good_body = (
            "**Goal:**\nAdd a todo list /info endpoint returning service metadata.\n\n"
            "## Acceptance Criteria\n- GET /info returns HTTP 200 JSON\n- Includes service name and git sha\n\n"
            "## Out of Scope\n- Authentication or admin endpoints\n\n"
            "## Verification\nRun `python3 -W error -m unittest discover -s tests` and curl `/info`.\n"
        )
        status, _, body = self._call(self.po_tok, "create_story", {
            "program_code": self.program, "vision_id": self.vision["id"],
            "title": "Add /info metadata endpoint", "body": good_body,
        })
        self.assertEqual(status, 200)
        good_story = json.loads(body["result"]["content"][0]["text"])["result"]
        status, _, body = self._call(self.factory_tok, "lint_story", {"story_id": good_story["id"]})
        self.assertEqual(status, 200)
        lint_ok = json.loads(body["result"]["content"][0]["text"])["result"]
        self.assertTrue(lint_ok["ok"], lint_ok)
        self.assertEqual(lint_ok["acceptance_criteria_count"], 2)

        # 3. plan_sprint -> start_sprint (human only) -> list_sprint_stories -> pause_sprint (factory allowed) -> resume_sprint (human only)
        status, _, body = self._call(self.po_tok, "plan_sprint", {
            "program_code": self.program, "goal": "Sprint 1", "story_ids": [good_story["id"]],
        })
        self.assertEqual(status, 200)
        sprint = json.loads(body["result"]["content"][0]["text"])["result"]
        self.assertEqual(sprint["status"], "planned")

        status, _, _ = self._call(self.factory_tok, "start_sprint", {"sprint_id": sprint["id"]})
        self.assertEqual(status, 403)
        status, _, _ = self._call(self.po_tok, "start_sprint", {"sprint_id": sprint["id"]})
        self.assertEqual(status, 403)

        status, _, body = self._call(self.mark_tok, "start_sprint", {"sprint_id": sprint["id"]})
        self.assertEqual(status, 200)
        started = json.loads(body["result"]["content"][0]["text"])["result"]
        self.assertEqual(started["status"], "active")
        self.assertIsNotNone(started["started_at"])

        status, _, body = self._call(self.factory_tok, "list_sprint_stories", {"sprint_id": sprint["id"]})
        self.assertEqual(status, 200)
        items = json.loads(body["result"]["content"][0]["text"])["result"]
        self.assertEqual([s["id"] for s in items], [good_story["id"]])

        status, _, body = self._call(self.factory_tok, "pause_sprint", {"sprint_id": sprint["id"], "reason": "escalation"})
        self.assertEqual(status, 200)
        paused = json.loads(body["result"]["content"][0]["text"])["result"]
        self.assertEqual(paused["status"], "paused")

        status, _, _ = self._call(self.po_tok, "resume_sprint", {"sprint_id": sprint["id"], "reason": "ai try"})
        self.assertEqual(status, 403)
        status, _, body = self._call(self.mark_tok, "resume_sprint", {"sprint_id": sprint["id"], "reason": "human ok"})
        self.assertEqual(status, 200)
        resumed = json.loads(body["result"]["content"][0]["text"])["result"]
        self.assertEqual(resumed["status"], "active")
        self.assertIsNotNone(resumed["started_at"])

        # Planned -> paused -> resumed is blocked while Sprint 1 is active, then succeeds once Sprint 1 closes
        status, _, body = self._call(self.po_tok, "plan_sprint", {
            "program_code": self.program, "goal": "Sprint 2", "story_ids": [good_story["id"]],
        })
        self.assertEqual(status, 200)
        sp2 = json.loads(body["result"]["content"][0]["text"])["result"]
        status, _, _ = self._call(self.po_tok, "pause_sprint", {"sprint_id": sp2["id"], "reason": "hold"})
        self.assertEqual(status, 200)
        status, _, err_body = self._call(self.mark_tok, "resume_sprint", {"sprint_id": sp2["id"], "reason": "go"})
        self.assertEqual(status, 200)
        self.assertTrue(err_body["result"].get("isError"))
        status, _, _ = self._call(self.mark_tok, "close_sprint", {"sprint_id": sprint["id"]})
        self.assertEqual(status, 200)
        status, _, body = self._call(self.mark_tok, "resume_sprint", {"sprint_id": sp2["id"], "reason": "go"})
        self.assertEqual(status, 200)
        sp2_resumed = json.loads(body["result"]["content"][0]["text"])["result"]
        self.assertEqual(sp2_resumed["status"], "active")
        self.assertIsNotNone(sp2_resumed["started_at"])

        # 4. story_history returns reviews and deployment_observations
        status, _, body = self._call(self.factory_tok, "request_review", {
            "story_id": good_story["id"], "target_sha": "d" * 40,
        })
        self.assertEqual(status, 200)
        rev_id = json.loads(body["result"]["content"][0]["text"])["result"]["id"]
        status, _, body = self._call(self.factory_tok, "record_evidence", {
            "story_id": good_story["id"], "kind": "test", "passed": True,
            "summary": "unit pass", "exit_code": 0, "artifact_sha256": "c" * 64,
        })
        self.assertEqual(status, 200)
        ev_id = json.loads(body["result"]["content"][0]["text"])["result"]["id"]
        status, _, body = self._call(self.factory_tok, "record_delivery", {
            "story_id": good_story["id"], "repo": "sovereignworks/sov-canary",
            "commit_sha": "d" * 40, "environment": "uat", "status": "verified",
            "evidence_ids": [ev_id],
        })
        self.assertEqual(status, 200)
        del_id = json.loads(body["result"]["content"][0]["text"])["result"]["id"]
        status, _, body = self._call(self.factory_tok, "record_observation", {
            "delivery_id": del_id, "kind": "feedback", "severity": "warn", "summary": "oracle observation",
        })
        self.assertEqual(status, 200)
        status, _, body = self._call(self.po_tok, "story_history", {"story_id": good_story["id"]})
        self.assertEqual(status, 200)
        hist = json.loads(body["result"]["content"][0]["text"])["result"]
        self.assertEqual([r["id"] for r in hist["reviews"]], [rev_id])
        self.assertEqual(len(hist["observations"]), 1)
        self.assertEqual(hist["observations"][0]["summary"], "oracle observation")


if __name__ == "__main__":
    unittest.main()

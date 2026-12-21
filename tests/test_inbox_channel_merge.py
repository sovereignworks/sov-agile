"""Real PG17 + HTTP + MCP tests for Inbox aliases, recipient validation, secret guard, and counts."""
import http.client
import json
import os
import threading
import unittest
from uuid import uuid4

from sov_agile import db, migrator
from sov_agile.cli import DEFAULT_MIGRATIONS
from sov_agile.server import create_server, validate_tokens
from sov_agile.store import AgileStore

DSN = os.environ.get("SOV_AGILE_TEST_DSN")


class TestInboxChannelMergeValidation(unittest.TestCase):
    def test_validate_tokens_requires_count_recipients_for_inbox_count_only(self):
        with self.assertRaises(ValueError):
            validate_tokens({"tok-a": {"principal": "hqops", "scope": "inbox_count_only"}})
        with self.assertRaises(ValueError):
            validate_tokens({
                "tok-a": {"principal": "hqops", "scope": "inbox_count_only", "count_recipients": []},
            })
        with self.assertRaises(ValueError):
            validate_tokens({
                "tok-a": {"principal": "hqops", "scope": "inbox_count_only", "count_recipients": ["bad!"]},
            })
        try:
            creds = validate_tokens({
                "tok-a": {
                    "principal": "hqops",
                    "scope": "inbox_count_only",
                    "count_recipients": ["architect", "hq"],
                },
            })
        except ValueError as exc:
            self.fail(f"inbox_count_only token config rejected: {exc}")
        self.assertEqual(creds[0][1][3], frozenset({"sovworks_architect", "hq"}))


@unittest.skipUnless(DSN, "SOV_AGILE_TEST_DSN is not set")
class TestInboxChannelMergePG17(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with db.connect(DSN) as conn:
            migrator.migrate(conn, DEFAULT_MIGRATIONS)

    def setUp(self):
        sfx = uuid4().hex[:8]
        self.sfx = sfx
        self.mark = f"mark-{sfx}"
        self.sender = f"snd-{sfx}"
        self.target = f"tgt-{sfx}"
        self.inactive = f"off-{sfx}"
        self.hqops = f"hqops-{sfx}"
        self.tokens = {
            f"tok-mark-{sfx}": {"principal": self.mark, "scope": "human"},
            f"tok-snd-{sfx}": {"principal": self.sender, "scope": "inbox_only"},
            f"tok-tgt-{sfx}": {"principal": self.target, "scope": "reader"},
        }
        self.mark_tok, self.snd_tok, self.tgt_tok = self.tokens.keys()
        self.hqops_tok = f"tok-hqops-{sfx}"
        self.store = AgileStore(DSN)
        self.store.upsert_principal(self.mark, "human", "Mark")
        self.store.upsert_principal(self.sender, "agent", "Sender", model_family="google")
        self.store.upsert_principal(self.target, "service", "Target")
        self.store.upsert_principal(self.inactive, "agent", "Inactive", model_family="openai", active=False)
        self.store.upsert_principal(self.hqops, "service", "HQOps")
        # Ensure canonical alias targets exist as active rows for alias resolution tests
        self.store.upsert_principal("filmstudio_prime", "agent", "Prime", model_family="openai")
        self.store.upsert_principal("sovworks_architect", "agent", "Architect", model_family="openai")
        self.srv = create_server(self.store, self.tokens, host="127.0.0.1", port=0)
        self.port = self.srv.server_address[1]
        t = threading.Thread(target=self.srv.serve_forever, daemon=True)
        t.start()
        self.addCleanup(t.join, 3.0)
        self.addCleanup(self.srv.server_close)
        self.addCleanup(self.srv.shutdown)

    def _rpc(self, token: str, op: str, args: dict):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        body = json.dumps({"schema_version": 1, "op": op, "args": args}).encode("utf-8")
        try:
            conn.request("POST", "/v1/rpc", body=body, headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {token}",
            })
            resp = conn.getresponse()
            return resp.status, json.loads(resp.read().decode("utf-8"))
        finally:
            conn.close()

    def _get(self, path: str, token: str):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            conn.request("GET", path, headers={"Authorization": f"Bearer {token}"})
            resp = conn.getresponse()
            return resp.status, json.loads(resp.read().decode("utf-8"))
        finally:
            conn.close()

    def _mcp(self, token: str, name: str, arguments: dict):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        body = json.dumps({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        }).encode("utf-8")
        try:
            conn.request("POST", "/mcp", body=body, headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {token}",
            })
            resp = conn.getresponse()
            return resp.status, json.loads(resp.read().decode("utf-8"))
        finally:
            conn.close()

    def test_aliases_unknown_and_inactive_recipients_and_broadcast(self):
        # Aliases resolve to canonical active IDs before write
        st, r1 = self._rpc(self.snd_tok, "post_handoff", {
            "recipient": "prime", "topic": "Alias check", "body": "Hello prime",
        })
        self.assertEqual(st, 200)
        self.assertEqual(r1["result"]["recipient"], "filmstudio_prime")

        st, r2 = self._rpc(self.snd_tok, "post_handoff", {
            "recipient": "Architect", "topic": "Alias check 2", "body": "Hello architect",
        })
        self.assertEqual(st, 200)
        self.assertEqual(r2["result"]["recipient"], "sovworks_architect")

        # Broadcast still allowed
        st, rb = self._rpc(self.snd_tok, "post_handoff", {
            "recipient": "all", "topic": "Broadcast", "body": "To all",
        })
        self.assertEqual(st, 200)
        self.assertEqual(rb["result"]["recipient"], "all")

        # Unknown and inactive recipients rejected with clear scoped suggestions
        for bad in (f"typo-{self.sfx}", self.inactive):
            st, err = self._rpc(self.snd_tok, "post_handoff", {
                "recipient": bad, "topic": "Nope", "body": "Should fail",
            })
            self.assertEqual(st, 400)
            self.assertEqual(err["error"], "unknown_recipient")
            self.assertIn(self.target, err["detail"])
            valid_section = err["detail"].split("valid: [", 1)[1]
            self.assertNotIn(self.inactive, valid_section)
            self.assertIn("prime->filmstudio_prime", err["detail"])

        # MCP parity for unknown recipient
        st, mcp_err = self._mcp(self.snd_tok, "post_handoff", {
            "recipient": f"missing-{self.sfx}", "topic": "Nope", "body": "Should fail",
        })
        self.assertEqual(st, 200)
        self.assertTrue(mcp_err["result"]["isError"])
        self.assertIn("unknown_recipient", mcp_err["result"]["content"][0]["text"])

    def test_secret_body_guard_blocks_secrets_without_echoing(self):
        secrets = [
            "-----BEGIN RSA PRIVATE KEY-----\nMIIE\n-----END RSA PRIVATE KEY-----",
            "ghp_" + "A" * 30,
            "sk-proj-" + "B" * 30,
            "eyJ" + "a" * 12 + ".eyJ" + "b" * 12 + "." + "c" * 12,
            "Bearer " + "D" * 30,
            "postgresql://user:supersecret@db.internal:5432/app",
        ]
        # Post valid handoff first to test reply guard
        st, created = self._rpc(self.snd_tok, "post_handoff", {
            "recipient": self.target,
            "topic": "Docs check",
            "body": "Use Authorization: Bearer <token> and commit sha 286634aacf928442da76604b63456b8d801f0996.",
        })
        self.assertEqual(st, 200)
        hid = created["result"]["id"]

        for sec in secrets:
            st, err = self._rpc(self.snd_tok, "post_handoff", {
                "recipient": self.target, "topic": "Leak", "body": f"oops {sec}",
            })
            self.assertEqual(st, 400)
            self.assertEqual(err["error"], "secret_detected")
            self.assertNotIn(sec, json.dumps(err))

            st, err = self._rpc(self.snd_tok, "reply_handoff", {
                "handoff_id": hid, "reply_text": f"reply {sec}",
            })
            self.assertEqual(st, 400)
            self.assertEqual(err["error"], "secret_detected")
            self.assertNotIn(sec, json.dumps(err))

        st, err = self._rpc(self.snd_tok, "post_handoff", {
            "recipient": self.target, "topic": "ghp_" + "Z" * 30, "body": "clean",
        })
        self.assertEqual(st, 400)
        self.assertEqual(err["error"], "secret_detected")

    def test_inbox_count_only_scope_and_allowlist_enforcement(self):
        # Seed 2 open + 1 replied for target
        for i in range(2):
            st, _ = self._rpc(self.snd_tok, "post_handoff", {
                "recipient": self.target, "topic": f"Open {i}", "body": f"Secret body {i}",
            })
            self.assertEqual(st, 200)
        st, r3 = self._rpc(self.snd_tok, "post_handoff", {
            "recipient": self.target, "topic": "To reply", "body": "Private",
        })
        self.assertEqual(st, 200)
        st, _ = self._rpc(self.snd_tok, "reply_handoff", {
            "handoff_id": r3["result"]["id"], "reply_text": "Done",
        })
        self.assertEqual(st, 200)

        hqops_tokens = {
            self.hqops_tok: {
                "principal": self.hqops,
                "scope": "inbox_count_only",
                "count_recipients": [self.target],
            },
        }
        try:
            ops_srv = create_server(self.store, hqops_tokens, host="127.0.0.1", port=0)
        except ValueError as exc:
            self.fail(f"inbox_count_only server rejected valid allowlist: {exc}")
        ops_port = ops_srv.server_address[1]
        ops_thread = threading.Thread(target=ops_srv.serve_forever, daemon=True)
        ops_thread.start()
        self.addCleanup(ops_thread.join, 3.0)
        self.addCleanup(ops_srv.server_close)
        self.addCleanup(ops_srv.shutdown)
        saved_port = self.port
        try:
            self.port = ops_port
            # Tool catalog exposes ONLY handoff_count
            st, tools_resp = self._get("/v1/tools", self.hqops_tok)
            self.assertEqual(st, 200)
            self.assertEqual([t["name"] for t in tools_resp["tools"]], ["handoff_count"])

            # Authorized count returns metadata only
            st, cnt = self._rpc(self.hqops_tok, "handoff_count", {"recipient": self.target})
            self.assertEqual(st, 200)
            self.assertEqual(cnt["result"], {
                "recipient": self.target, "open": 2, "acked": 0, "replied": 1, "closed": 0, "unread": 2,
            })
            self.assertNotIn("Secret body", json.dumps(cnt))

            # MCP parity
            st, mcnt = self._mcp(self.hqops_tok, "handoff_count", {"recipient": self.target})
            self.assertEqual(st, 200)
            self.assertFalse(mcnt["result"]["isError"])
            self.assertEqual(json.loads(mcnt["result"]["content"][0]["text"])["result"]["unread"], 2)

            # Denied: other recipients, omitted recipient, read/write inbox ops, SSE stream
            self.assertEqual(self._rpc(self.hqops_tok, "handoff_count", {"recipient": self.sender})[0], 403)
            self.assertEqual(self._rpc(self.hqops_tok, "handoff_count", {})[0], 403)
            self.assertEqual(self._rpc(self.hqops_tok, "list_handoffs", {})[0], 403)
            self.assertEqual(self._rpc(self.hqops_tok, "post_handoff", {
                "recipient": self.target, "topic": "X", "body": "Y",
            })[0], 403)
            self.assertEqual(self._rpc(self.hqops_tok, "query_backlog", {})[0], 403)
            self.assertEqual(self._get(f"/v1/inbox/stream?recipient={self.target}", self.hqops_tok)[0], 403)
        finally:
            self.port = saved_port

        # reader caller can count self, not another recipient; inbox_only stays unchanged
        st, self_cnt = self._rpc(self.tgt_tok, "handoff_count", {})
        self.assertEqual(st, 200)
        self.assertEqual(self_cnt["result"]["open"], 2)
        self.assertEqual(self._rpc(self.tgt_tok, "handoff_count", {"recipient": self.sender})[0], 403)
        self.assertEqual(self._rpc(self.snd_tok, "handoff_count", {})[0], 403)

        # human can count any active recipient
        st, h_cnt = self._rpc(self.mark_tok, "handoff_count", {"recipient": self.target})
        self.assertEqual(st, 200)
        self.assertEqual(h_cnt["result"]["replied"], 1)

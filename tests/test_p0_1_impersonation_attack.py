import http.client
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.parse
from inspect import signature
from uuid import uuid4

import psycopg

from sov_agile import db, migrator
from sov_agile.cli import DEFAULT_MIGRATIONS
from sov_agile.server import create_server
from sov_agile.store import AgileStore

DSN = os.environ.get("SOV_AGILE_TEST_DSN")


def _call(func, values):
    params = signature(func).parameters
    return func(**{name: values[name] for name in params if name in values})


def _result_id(result):
    if isinstance(result, dict):
        for key in ("id", "story_id", "vision_id", "artifact_id"):
            if result.get(key):
                return result[key]
    return str(result)


def _result_sha(result):
    if isinstance(result, dict):
        for key in ("sha256", "content_sha256", "target_sha256", "hash"):
            if result.get(key):
                return result[key]
    return str(result)


@unittest.skipUnless(DSN, "SOV_AGILE_TEST_DSN is not set")
class ImpersonationAttackTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with db.connect(DSN) as conn:
            migrator.migrate(conn, DEFAULT_MIGRATIONS)

    def _principal(self, store, suffix, role, kind, model_family=None):
        pid = f"{role}-{suffix}"
        values = {"id": pid, "kind": kind, "display_name": f"{role} {suffix}", "name": f"{role} {suffix}", "model_family": model_family}
        _call(store.upsert_principal, values)
        return pid

    def _seed_story(self, store, suffix, mark_id):
        program_code = f"PRG-{suffix}"
        base = {"code": program_code, "program_code": program_code, "name": f"Program {suffix}", "title": f"Vision {suffix}", "body": "Build a safe agile factory.", "content": "Build a safe agile factory.", "description": "Build a safe agile factory.", "authored_by": mark_id, "actor_id": mark_id, "created_by": mark_id, "owner_id": mark_id, "version": 1}
        _call(store.upsert_program, base)
        vision_id = _result_id(_call(store.create_vision, base))
        story_values = dict(base)
        story_values.update({"vision_id": vision_id, "title": f"Story {suffix}", "acceptance_criteria": ["Approvals require a human"], "labels": [], "priority": 1})
        story_id = _result_id(_call(store.create_story, story_values))
        sha_values = {"program_code": program_code, "artifact_kind": "story", "artifact_id": story_id, "kind": "story", "id": story_id}
        real_sha = _result_sha(_call(store.artifact_content_sha256, sha_values))
        return program_code, story_id, real_sha

    @staticmethod
    def _stop(srv):
        srv.shutdown()
        srv.server_close()

    def _start(self, tokens):
        srv = create_server(AgileStore(DSN), tokens, host="127.0.0.1", port=0)
        thread = threading.Thread(target=srv.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(self._stop, srv)
        return f"http://127.0.0.1:{srv.server_address[1]}"

    def _request(self, base, method, path, token, payload=None):
        data = None if payload is None else json.dumps(payload).encode("utf-8")
        headers = {"Authorization": "Bearer" + " " + token}
        if data is not None:
            headers["Content-Type"] = "application/json"
        parts = urllib.parse.urlsplit(base)
        conn = http.client.HTTPConnection(parts.hostname, parts.port, timeout=10)
        try:
            conn.request(method, path, body=data, headers=headers)
            resp = conn.getresponse()
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
        finally:
            conn.close()

    def _rpc(self, base, token, op, args):
        return self._request(base, "POST", "/v1/rpc", token, {"schema_version": 1, "op": op, "args": args})

    def _principal_row(self, pid):
        with psycopg.connect(DSN) as conn:
            row = conn.execute("SELECT kind, model_family FROM principals WHERE id = %s", (pid,)).fetchone()
        self.assertIsNotNone(row)
        return row

    def _approval_count(self, story_id):
        with psycopg.connect(DSN) as conn:
            row = conn.execute("SELECT COUNT(*) FROM approvals WHERE artifact_id = %s", (story_id,)).fetchone()
        return row[0]

    def _sign_args(self, program_code, story_id, real_sha, quote):
        return {"program_code": program_code, "artifact_kind": "story", "artifact_id": story_id, "target_sha256": real_sha, "outcome": "approved", "verbatim_quote": quote}

    def test_mcp_holds_single_token_no_dsn_and_talks_http(self):
        suffix = uuid4().hex[:8]
        store = AgileStore(DSN)
        mark_id = self._principal(store, suffix, "mark", "human")
        agent_id = self._principal(store, suffix, "attacker", "agent", "openai")
        program_code, story_id, real_sha = self._seed_story(store, suffix, mark_id)
        mark_tok, agent_tok = uuid4().hex, uuid4().hex
        base = self._start({mark_tok: {"principal": mark_id, "scope": "human"}, agent_tok: {"principal": agent_id, "scope": "factory"}})
        # 00560806: MCP token via temp 0400 SOV_AGILE_MCP_TOKEN_FILE instead of SOV_AGILE_MCP_TOKEN env.
        token_file = tempfile.NamedTemporaryFile("w", delete=False, encoding="utf-8")
        token_file.write(agent_tok)
        token_file.close()
        os.chmod(token_file.name, 0o400)
        self.addCleanup(os.unlink, token_file.name)
        child_env = {"PATH": os.environ.get("PATH", ""), "HOME": os.environ.get("HOME", ""), "SOV_AGILE_MCP_TOKEN_FILE": token_file.name}
        if os.environ.get("PYTHONPATH"):
            child_env["PYTHONPATH"] = os.environ["PYTHONPATH"]
        requests = [
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "attack", "version": "1"}}},
            {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
            {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "list_programs", "arguments": {}}},
            {"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "sign_approval", "arguments": self._sign_args(program_code, story_id, real_sha, "forged by agent")}},
        ]
        payload = "\n".join(json.dumps(item) for item in requests) + "\n"
        proc = subprocess.Popen([sys.executable, "-m", "sov_agile", "mcp", "--url", base], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=child_env)
        out, err = proc.communicate(input=payload, timeout=15)
        self.assertEqual(proc.returncode, 0, err)
        responses = [json.loads(line) for line in out.splitlines() if line.strip()]
        self.assertEqual(len(responses), 4)
        tool_names = [tool["name"] for tool in responses[1]["result"]["tools"]]
        self.assertNotIn("upsert_principal", tool_names)
        self.assertFalse(responses[2]["result"]["isError"])
        self.assertTrue(responses[3]["result"]["isError"])
        self.assertIn("forbidden", responses[3]["result"]["content"][0]["text"].lower())
        self.assertEqual(self._approval_count(story_id), 0)
        refused = subprocess.run([sys.executable, "-m", "sov_agile", "mcp", "--dsn", DSN], input="", capture_output=True, text=True, timeout=15, env=child_env)
        self.assertNotEqual(refused.returncode, 0)

    def test_network_rpc_cannot_upsert_principal_or_self_promote_to_human(self):
        suffix = uuid4().hex[:8]
        store = AgileStore(DSN)
        mark_id = self._principal(store, suffix, "mark", "human")
        admin_id = self._principal(store, suffix, "adminsvc", "service")
        attacker_id = self._principal(store, suffix, "attacker", "agent", "openai")
        program_code, story_id, real_sha = self._seed_story(store, suffix, mark_id)
        mark_tok, admin_tok, agent_tok = uuid4().hex, uuid4().hex, uuid4().hex
        base = self._start({mark_tok: {"principal": mark_id, "scope": "human"}, admin_tok: {"principal": admin_id, "scope": "admin"}, agent_tok: {"principal": attacker_id, "scope": "factory"}})
        status, payload = self._request(base, "GET", "/v1/tools", mark_tok)
        self.assertEqual(status, 200)
        self.assertNotIn("upsert_principal", [tool["name"] for tool in payload["tools"]])
        args = {"id": attacker_id, "kind": "human", "display_name": "Promoted", "model_family": "anthropic"}
        for token in (admin_tok, mark_tok):
            status, _payload = self._rpc(base, token, "upsert_principal", args)
            self.assertIn(status, (400, 403, 404))
        row = self._principal_row(attacker_id)
        self.assertEqual(row[0], "agent")
        self.assertEqual(row[1], "openai")
        sign_args = self._sign_args(program_code, story_id, real_sha, "Approved by admin service")
        status, _payload = self._rpc(base, admin_tok, "sign_approval", sign_args)
        self.assertEqual(status, 403)

    def test_offline_admin_cli_can_upsert_principal_on_db_host(self):
        suffix = uuid4().hex[:8]
        new_id = f"cli-{suffix}"
        # 00560806: admin DSN via temp 0400 --dsn-file instead of --dsn flag.
        dsn_file = tempfile.NamedTemporaryFile("w", delete=False, encoding="utf-8")
        dsn_file.write(DSN)
        dsn_file.close()
        os.chmod(dsn_file.name, 0o400)
        self.addCleanup(os.unlink, dsn_file.name)
        result = subprocess.run([sys.executable, "-m", "sov_agile", "admin-upsert-principal", "--dsn-file", dsn_file.name, "--id", new_id, "--kind", "agent", "--display-name", "CLI Agent", "--model-family", "meta"], capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, 0, result.stderr)
        row = self._principal_row(new_id)
        self.assertEqual(row[0], "agent")
        self.assertEqual(row[1], "meta")

    def test_explicit_token_scope_reconciled_with_principal_kind_and_active(self):
        suffix = uuid4().hex[:8]
        store = AgileStore(DSN)
        mark_id = self._principal(store, suffix, "mark", "human")
        attacker_id = self._principal(store, suffix, "attacker", "agent", "openai")
        inactive_id = self._principal(store, suffix, "inactive", "human")
        with psycopg.connect(DSN) as conn:
            conn.execute("UPDATE principals SET active = FALSE WHERE id = %s", (inactive_id,))
            conn.commit()
        program_code, story_id, real_sha = self._seed_story(store, suffix, mark_id)
        elevated_human, elevated_admin, inactive_tok, reader_tok, honest_tok = uuid4().hex, uuid4().hex, uuid4().hex, uuid4().hex, uuid4().hex
        base = self._start({elevated_human: {"principal": attacker_id, "scope": "human"}, elevated_admin: {"principal": attacker_id, "scope": "admin"}, inactive_tok: {"principal": inactive_id, "scope": "human"}, reader_tok: {"principal": mark_id, "scope": "reader"}, honest_tok: {"principal": mark_id, "scope": "human"}})
        sign_args = self._sign_args(program_code, story_id, real_sha, "Approved by Mark")
        status, _p = self._rpc(base, elevated_human, "list_programs", {})
        self.assertIn(status, (401, 403))
        status, _p = self._rpc(base, elevated_human, "sign_approval", sign_args)
        self.assertIn(status, (401, 403))
        status, _p = self._rpc(base, elevated_admin, "upsert_program", {"code": f"EVIL-{suffix}", "title": "Evil"})
        self.assertIn(status, (401, 403))
        status, _p = self._rpc(base, inactive_tok, "list_programs", {})
        self.assertIn(status, (401, 403))
        status, _p = self._rpc(base, reader_tok, "list_programs", {})
        self.assertEqual(status, 200)
        status, _p = self._rpc(base, reader_tok, "sign_approval", sign_args)
        self.assertEqual(status, 403)
        status, _p = self._rpc(base, honest_tok, "sign_approval", sign_args)
        self.assertEqual(status, 200)
        with psycopg.connect(DSN) as conn:
            row = conn.execute("SELECT signer_id FROM approvals WHERE artifact_id = %s", (story_id,)).fetchone()
        self.assertIsNotNone(row)
        self.assertEqual(row[0], mark_id)


if __name__ == "__main__":
    unittest.main()

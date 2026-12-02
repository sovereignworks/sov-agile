import http.client
import json
import os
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


def _po_args(func, program_code, po_principal_id, content=None, privacy_tier=None, max_privacy_tier=None):
    args = {}
    for name, param in signature(func).parameters.items():
        if name == "self":
            continue
        if name in ("program_code", "code", "program"):
            args[name] = program_code
        elif "po_principal" in name or name == "principal_id":
            args[name] = po_principal_id
        elif "max_privacy" in name:
            if max_privacy_tier is not None:
                args[name] = max_privacy_tier
            elif param.default is signature(func).parameters[name].empty:
                args[name] = "external_ok"
        elif "privacy" in name:
            args[name] = privacy_tier if privacy_tier is not None else "external_ok"
        elif name in ("category", "kind", "topic", "label", "memory_kind", "entry_kind"):
            args[name] = "fact"
        elif name in ("content", "text", "body", "value", "fact", "memory", "entry"):
            args[name] = content if content is not None else "fact"
        elif param.default is not param.empty:
            continue
        else:
            args[name] = content if content is not None else "fact"
    return args


@unittest.skipUnless(DSN, "SOV_AGILE_TEST_DSN is not set")
class PoMemoryPrivacyAttackTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with db.connect(DSN) as conn:
            migrator.migrate(conn, DEFAULT_MIGRATIONS)

    def _principal(self, store, pid, kind, model_family):
        values = {"id": pid, "kind": kind, "display_name": pid, "name": pid, "model_family": model_family}
        _call(store.upsert_principal, values)
        return pid

    def _seed_program(self, store, authored_by):
        values = {"code": "P1", "program_code": "P1", "name": "Program P1", "title": "Program P1", "body": "Build a safe agile factory.", "content": "Build a safe agile factory.", "description": "Build a safe agile factory.", "authored_by": authored_by, "actor_id": authored_by, "created_by": authored_by, "owner_id": authored_by, "version": 1}
        _call(store.upsert_program, values)
        return "P1"

    def _remember_direct(self, store, program_code, po_principal_id, content, privacy_tier):
        values = {"program_code": program_code, "code": program_code, "program": program_code, "po_principal_id": po_principal_id, "principal_id": po_principal_id, "category": "fact", "kind": "fact", "topic": "fact", "label": "fact", "memory_kind": "fact", "entry_kind": "fact", "content": content, "text": content, "body": content, "value": content, "fact": content, "memory": content, "entry": content, "privacy_tier": privacy_tier, "max_privacy_tier": privacy_tier}
        return _call(store.po_remember, values)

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
        headers = {"Authorization": "Bear" + "er " + token}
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

    def test_human_and_admin_cannot_lift_po_principal_id_binding(self):
        store = AgileStore(DSN)
        mark_id = self._principal(store, "mark", "human", "human")
        admin_id = self._principal(store, "ops_admin", "service", "none")
        sage_id = self._principal(store, "sage", "po", "openai")
        program_code = self._seed_program(store, mark_id)
        store.po_remember("P1", "sage", "fact", "sage-private-secret", privacy_tier="local_only")
        mark_tok, admin_tok, sage_tok = uuid4().hex, uuid4().hex, uuid4().hex
        base = self._start({mark_tok: {"principal": mark_id, "scope": "human"}, admin_tok: {"principal": admin_id, "scope": "admin"}, sage_tok: {"principal": sage_id, "scope": "po"}})
        recall_args = _po_args(AgileStore.po_recall, program_code, "sage")
        remember_args = _po_args(AgileStore.po_remember, program_code, "sage", content="lift-attempt-secret", privacy_tier="local_only")
        status, _payload = self._rpc(base, mark_tok, "po_recall", recall_args)
        self.assertEqual(status, 403)
        status, _payload = self._rpc(base, mark_tok, "po_remember", remember_args)
        self.assertEqual(status, 403)
        status, _payload = self._rpc(base, admin_tok, "po_recall", recall_args)
        self.assertEqual(status, 403)
        status, _payload = self._rpc(base, admin_tok, "po_remember", remember_args)
        self.assertEqual(status, 403)

    def test_external_po_and_agent_cannot_request_local_only_or_redacted_privacy_tier(self):
        store = AgileStore(DSN)
        sage_id = self._principal(store, "sage", "po", "openai")
        worker_id = self._principal(store, "worker", "agent", "meta")
        program_code = self._seed_program(store, sage_id)
        self._remember_direct(store, program_code, sage_id, "external-ok-fact", "external_ok")
        self._remember_direct(store, program_code, sage_id, "external-redacted-fact", "external_redacted")
        self._remember_direct(store, program_code, sage_id, "secret-local-only-token", "local_only")
        sage_tok, worker_tok = uuid4().hex, uuid4().hex
        base = self._start({sage_tok: {"principal": sage_id, "scope": "po"}, worker_tok: {"principal": worker_id, "scope": "factory"}})
        status, _payload = self._rpc(base, sage_tok, "po_recall", _po_args(AgileStore.po_recall, program_code, sage_id, max_privacy_tier="local_only"))
        self.assertEqual(status, 403)
        status, _payload = self._rpc(base, sage_tok, "po_recall", _po_args(AgileStore.po_recall, program_code, sage_id, max_privacy_tier="external_redacted"))
        self.assertEqual(status, 403)
        status, payload = self._rpc(base, sage_tok, "po_recall", _po_args(AgileStore.po_recall, program_code, sage_id))
        self.assertEqual(status, 200)
        blob = json.dumps(payload)
        self.assertIn("external-ok-fact", blob)
        self.assertNotIn("external-redacted-fact", blob)
        self.assertNotIn("secret-local-only-token", blob)

    def test_nonlocal_admin_cannot_recall_local_only_while_human_and_local_po_can_recall_own(self):
        store = AgileStore(DSN)
        admin_id = self._principal(store, "ops_admin", "service", "none")
        mark_id = self._principal(store, "mark", "human", "human")
        local_po_id = self._principal(store, "local_po", "po", "local")
        program_code = self._seed_program(store, mark_id)
        self._remember_direct(store, program_code, admin_id, "ops-admin-local-secret", "local_only")
        self._remember_direct(store, program_code, mark_id, "mark-local-secret", "local_only")
        self._remember_direct(store, program_code, local_po_id, "local-po-local-secret", "local_only")
        admin_tok, mark_tok, local_po_tok = uuid4().hex, uuid4().hex, uuid4().hex
        base = self._start({admin_tok: {"principal": admin_id, "scope": "admin"}, mark_tok: {"principal": mark_id, "scope": "human"}, local_po_tok: {"principal": local_po_id, "scope": "po"}})
        status, _payload = self._rpc(base, admin_tok, "po_recall", _po_args(AgileStore.po_recall, program_code, admin_id, max_privacy_tier="local_only"))
        self.assertEqual(status, 403)
        status, payload = self._rpc(base, mark_tok, "po_recall", _po_args(AgileStore.po_recall, program_code, mark_id, max_privacy_tier="local_only"))
        self.assertEqual(status, 200)
        self.assertIn("mark-local-secret", json.dumps(payload))
        status, payload = self._rpc(base, local_po_tok, "po_recall", _po_args(AgileStore.po_recall, program_code, local_po_id, max_privacy_tier="local_only"))
        self.assertEqual(status, 200)
        self.assertIn("local-po-local-secret", json.dumps(payload))


if __name__ == "__main__":
    unittest.main()

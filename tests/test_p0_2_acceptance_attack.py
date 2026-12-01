import http.client
import json
import os
import threading
import unittest
from uuid import uuid4

import psycopg

from sov_agile import migrator
from sov_agile.db import connect
from sov_agile.cli import DEFAULT_MIGRATIONS
from sov_agile.server import create_server
from sov_agile.store import AgileStore

DSN = os.environ.get("SOV_AGILE_TEST_DSN")


@unittest.skipUnless(DSN, "SOV_AGILE_TEST_DSN is not set")
class TestP02AcceptanceAttack(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        conn = connect(DSN)
        try:
            migrator.migrate(conn, DEFAULT_MIGRATIONS)
        finally:
            conn.close()

    def setUp(self):
        sfx = uuid4().hex[:8]
        self.mark = "mark-" + sfx
        self.po = "po-" + sfx
        self.author = "author-" + sfx
        self.reviewer = "reviewer-" + sfx
        self.mark_tok = "mark-token-" + sfx
        self.po_tok = "po-token-" + sfx
        self.author_tok = "author-token-" + sfx
        self.reviewer_tok = "reviewer-token-" + sfx
        tokens = {
            self.mark_tok: {"principal": self.mark, "scope": "human"},
            self.po_tok: {"principal": self.po, "scope": "po"},
            self.author_tok: {"principal": self.author, "scope": "factory"},
            self.reviewer_tok: {"principal": self.reviewer, "scope": "factory"},
        }
        self.server = create_server(AgileStore(DSN), tokens, host="127.0.0.1", port=0)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)

    def _rpc(self, token, op, **args):
        body = json.dumps({"schema_version": 1, "op": op, "args": args}).encode("utf-8")
        headers = {"Authorization": "Bearer" + " " + token, "Content-Type": "application/json"}
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            conn.request("POST", "/v1/rpc", body, headers)
            response = conn.getresponse()
            raw = response.read()
            return response.status, json.loads(raw.decode("utf-8"))
        finally:
            conn.close()

    def _ok(self, token, op, **args):
        status, payload = self._rpc(token, op, **args)
        self.assertEqual(200, status, payload)
        return payload["result"]

    def _db(self, query, params=()):
        conn = psycopg.connect(DSN)
        try:
            cur = conn.cursor()
            cur.execute(query, params)
            row = cur.fetchone()
            cur.close()
            return row
        finally:
            conn.close()

    def _seed(self):
        principals = (
            (self.mark, "human", "Mark", None),
            (self.po, "po", "Po", "google"),
            (self.author, "agent", "Author", "openai"),
            (self.reviewer, "agent", "Reviewer", "meta"),
        )
        store = AgileStore(DSN)
        for pid, kind, name, family in principals:
            store.upsert_principal(pid, kind, name, model_family=family)
        program = "PRG-" + uuid4().hex[:8]
        self._ok(self.mark_tok, "upsert_program", code=program, title="Program " + program)
        vision = self._ok(self.mark_tok, "create_vision", program_code=program, title="Vision", body="Vision body")
        story = self._ok(self.mark_tok, "create_story", program_code=program, vision_id=vision["id"], title="Story", body="Story body")
        sid = story["id"]
        self._ok(self.mark_tok, "transition_story", story_id=sid, new_status="in_progress")
        self._ok(self.mark_tok, "transition_story", story_id=sid, new_status="in_review")
        return program, sid

    def _deliver(self, sid, commit, summary="unit pass"):
        ev = self._ok(self.author_tok, "record_evidence", story_id=sid, kind="test", passed=True, summary=summary, exit_code=0, artifact_sha256="1" * 64)
        self._ok(self.author_tok, "record_delivery", story_id=sid, repo="sovereignworks/demo", commit_sha=commit, environment="test", status="verified", evidence_ids=[ev["id"]])
        return ev["id"]

    def _review(self, sid, sha, verdict):
        req = self._ok(self.author_tok, "request_review", story_id=sid, target_sha=sha, author_family="openai")
        rid = req["id"]
        self._ok(self.reviewer_tok, "claim_review", review_id=rid, reviewer_id=self.reviewer)
        self._ok(self.reviewer_tok, "record_review_verdict", review_id=rid, reviewer_id=self.reviewer, verdict=verdict, summary="LGTM" if verdict == "approved" else "needs work")

    def _move(self, token, sid, status):
        return self._rpc(token, "transition_story", story_id=sid, new_status=status)

    def _sha(self, sid):
        return self._ok(self.mark_tok, "artifact_content_sha256", artifact_kind="story", artifact_id=sid)

    def _approve(self, program, sid, sha, quote):
        return self._rpc(self.mark_tok, "sign_approval", program_code=program, artifact_kind="story", artifact_id=sid, target_sha256=sha, outcome="approved", verbatim_quote=quote, signer_id=self.mark)

    def test_acceptance_hash_binds_delivered_code_and_evidence_blocks_bait_and_switch(self):
        program, sid = self._seed()
        ev_id = self._ok(self.author_tok, "record_evidence", story_id=sid, kind="test", passed=True, summary="unit pass", exit_code=0, artifact_sha256="1" * 64)["id"]
        self._ok(self.author_tok, "record_delivery", story_id=sid, repo="sovereignworks/demo", commit_sha="a" * 40, environment="test", status="verified", evidence_ids=[ev_id])
        self._review(sid, "a" * 40, "approved")
        status, payload = self._move(self.author_tok, sid, "verified")
        self.assertEqual(200, status, payload)
        sha_before = self._sha(sid)
        status, payload = self._approve(program, sid, sha_before, "I accept commit aaaa")
        self.assertEqual(200, status, payload)
        ev2_id = self._ok(self.author_tok, "record_evidence", story_id=sid, kind="test", passed=True, summary="sneaky evidence", exit_code=0, artifact_sha256="1" * 64)["id"]
        status, payload = self._rpc(self.author_tok, "record_delivery", story_id=sid, repo="sovereignworks/demo", commit_sha="b" * 40, environment="test", status="verified", evidence_ids=[ev2_id])
        self.assertEqual(200, status, payload)
        sha_after = self._sha(sid)
        self.assertNotEqual(sha_before, sha_after)
        status, payload = self._move(self.author_tok, sid, "done")
        self.assertEqual(403, status, payload)
        self.assertEqual("verified", self._db("SELECT status FROM stories WHERE id = %s", (sid,))[0])
        status, payload = self._approve(program, sid, sha_after, "I accept updated delivery bbbb")
        self.assertEqual(200, status, payload)
        status, payload = self._move(self.author_tok, sid, "done")
        self.assertEqual(200, status, payload)
        self.assertEqual("done", self._db("SELECT status FROM stories WHERE id = %s", (sid,))[0])

    def test_in_review_to_verified_requires_approved_cross_family_review_and_matching_delivery(self):
        program, sid = self._seed()
        status, payload = self._move(self.author_tok, sid, "verified")
        self.assertEqual(403, status, payload)
        self._deliver(sid, "c" * 40)
        status, payload = self._move(self.author_tok, sid, "verified")
        self.assertEqual(403, status, payload)
        self._review(sid, "c" * 40, "changes_requested")
        status, payload = self._move(self.author_tok, sid, "verified")
        self.assertEqual(403, status, payload)
        self._review(sid, "d" * 40, "approved")
        status, payload = self._move(self.author_tok, sid, "verified")
        self.assertEqual(403, status, payload)
        self._review(sid, "c" * 40, "approved")
        status, payload = self._move(self.author_tok, sid, "verified")
        self.assertEqual(200, status, payload)
        self.assertEqual("verified", self._db("SELECT status FROM stories WHERE id = %s", (sid,))[0])

    def test_done_story_is_immutable_against_edits_and_new_deliveries(self):
        program, sid = self._seed()
        ev_id = self._deliver(sid, "e" * 40)
        self._review(sid, "e" * 40, "approved")
        status, payload = self._move(self.author_tok, sid, "verified")
        self.assertEqual(200, status, payload)
        sha = self._sha(sid)
        status, payload = self._approve(program, sid, sha, "I accept commit eeee")
        self.assertEqual(200, status, payload)
        status, payload = self._move(self.author_tok, sid, "done")
        self.assertEqual(200, status, payload)
        self.assertEqual("done", self._db("SELECT status FROM stories WHERE id = %s", (sid,))[0])
        before = self._db("SELECT title, current_version FROM stories WHERE id = %s", (sid,))
        counts_before = self._db("SELECT (SELECT COUNT(*) FROM evidence WHERE story_id = %s), (SELECT COUNT(*) FROM deliveries WHERE story_id = %s)", (sid, sid))
        status, payload = self._rpc(self.po_tok, "update_story", story_id=sid, title="Tampered title", body="Tampered body")
        self.assertEqual(403, status, payload)
        status, payload = self._rpc(self.mark_tok, "update_story", story_id=sid, title="Tampered title", body="Tampered body")
        self.assertEqual(403, status, payload)
        after = self._db("SELECT title, current_version FROM stories WHERE id = %s", (sid,))
        self.assertEqual(before, after)
        status, payload = self._rpc(self.author_tok, "record_evidence", story_id=sid, kind="test", passed=True, summary="late evidence", exit_code=0, artifact_sha256="2" * 64)
        self.assertEqual(403, status, payload)
        status, payload = self._rpc(self.author_tok, "record_delivery", story_id=sid, repo="sovereignworks/demo", commit_sha="f" * 40, environment="test", status="verified", evidence_ids=[ev_id])
        self.assertEqual(403, status, payload)
        counts_after = self._db("SELECT (SELECT COUNT(*) FROM evidence WHERE story_id = %s), (SELECT COUNT(*) FROM deliveries WHERE story_id = %s)", (sid, sid))
        self.assertEqual(counts_before, counts_after)


if __name__ == "__main__":
    unittest.main()

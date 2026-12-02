"""Adversarial cross-family review attacks against the real HTTP service."""
import http.client
import json
import os
import threading
import unittest
from uuid import uuid4

import psycopg

from sov_agile.cli import DEFAULT_MIGRATIONS
from sov_agile import migrator
from sov_agile.db import connect
from sov_agile.server import create_server
from sov_agile.store import AgileStore

DSN = os.environ.get("SOV_AGILE_TEST_DSN")
TOKENS = {
    "mark-token": "mark",
    "author-token": "author_a",
    "accomplice-token": "accomplice",
    "reviewer-token": "reviewer",
}


@unittest.skipUnless(DSN, "SOV_AGILE_TEST_DSN is not set")
class CrossFamilyReviewAttackTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with connect(DSN) as conn:
            migrator.migrate(conn, DEFAULT_MIGRATIONS)
        cls.server = create_server(AgileStore(DSN), TOKENS, "127.0.0.1", 0)
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join(timeout=5)

    def _rpc(self, token, op, args):
        body = json.dumps(
            {"schema_version": 1, "op": op, "args": args}
        ).encode("utf-8")
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            conn.request(
                "POST",
                "/v1/rpc",
                body=body,
                headers={"Authorization": "Bearer" + " " + token, "Content-Type": "application/json"},
            )
            response = conn.getresponse()
            raw = response.read()
            return response.status, json.loads(raw.decode("utf-8"))
        finally:
            conn.close()

    def _seed_story(self, with_delivery_sha=None):
        store = AgileStore(DSN)
        store.upsert_principal("mark", "human", "Mark")
        store.upsert_principal(
            "author_a", "agent", "Author A", model_family="openai"
        )
        store.upsert_principal(
            "accomplice", "agent", "Accomplice", model_family="openai"
        )
        store.upsert_principal(
            "reviewer", "agent", "Reviewer", model_family="meta"
        )
        code = "P03-" + uuid4().hex[:12]
        store.upsert_program(code, "Cross-family review attacks")
        vision = store.create_vision(
            code, "Vision", "Vision body", authored_by="mark"
        )
        story = store.create_story(
            code, vision["id"], "Story", "Story body", actor_id="mark"
        )
        if with_delivery_sha is not None:
            evidence = store.record_evidence(
                story["id"],
                "test",
                True,
                "passing evidence",
                recorded_by="author_a",
            )
            store.record_delivery(
                story["id"],
                "repo",
                with_delivery_sha,
                "uat",
                evidence_ids=[evidence["id"]],
                delivered_by="author_a",
            )
        return story["id"]

    def _insert_approved_review(self, story_id):
        review_id = uuid4().hex
        with psycopg.connect(DSN) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO review_requests "
                    "(id, story_id, target_sha, author_family, status, "
                    "claimed_by, verdict_family, verdict_summary) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                    (
                        review_id,
                        story_id,
                        "c" * 40,
                        "openai",
                        "approved",
                        "reviewer",
                        "meta",
                        "LGTM",
                    ),
                )
        return review_id

    def _review_status(self, review_id):
        with psycopg.connect(DSN) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT status FROM review_requests WHERE id = %s",
                    (review_id,),
                )
                return cur.fetchone()[0]

    def test_author_cannot_spoof_author_family_to_self_review(self):
        sid = self._seed_story("a" * 40)
        status, _payload = self._rpc(
            "author-token",
            "request_review",
            {
                "story_id": sid,
                "target_sha": "a" * 40,
                "author_family": "meta",
            },
        )
        self.assertIn(status, (400, 403))
        status, payload = self._rpc(
            "author-token",
            "request_review",
            {"story_id": sid, "target_sha": "a" * 40},
        )
        self.assertEqual(status, 200)
        self.assertEqual(payload["result"]["author_family"], "openai")
        review_id = payload["result"]["id"]
        status, _payload = self._rpc(
            "accomplice-token", "claim_review", {"review_id": review_id}
        )
        self.assertEqual(status, 403)
        status, _payload = self._rpc(
            "reviewer-token", "claim_review", {"review_id": review_id}
        )
        self.assertEqual(status, 200)
        status, _payload = self._rpc(
            "reviewer-token",
            "record_review_verdict",
            {
                "review_id": review_id,
                "verdict": "approved",
                "summary": "LGTM",
            },
        )
        self.assertEqual(status, 200)

    def test_other_family_accomplice_cannot_spoof_delivery_author_family(self):
        sid = self._seed_story("b" * 40)
        status, _payload = self._rpc(
            "reviewer-token",
            "request_review",
            {
                "story_id": sid,
                "target_sha": "b" * 40,
                "author_family": "meta",
            },
        )
        self.assertIn(status, (400, 403))
        status, payload = self._rpc(
            "author-token",
            "request_review",
            {"story_id": sid, "target_sha": "b" * 40},
        )
        self.assertEqual(status, 200)
        self.assertEqual(payload["result"]["author_family"], "openai")
        status, _payload = self._rpc(
            "reviewer-token",
            "request_review",
            {"story_id": sid, "target_sha": "b" * 40},
        )
        self.assertEqual(status, 403)

    def test_record_review_merge_requires_non_author_identity_and_mandatory_target_sha(self):
        sid = self._seed_story()
        rid1 = self._insert_approved_review(sid)
        rid2 = self._insert_approved_review(sid)
        status, _payload = self._rpc(
            "reviewer-token",
            "record_review_merge",
            {"review_id": rid1, "merge_sha": "m" * 40},
        )
        self.assertEqual(status, 400)
        self.assertEqual(self._review_status(rid1), "approved")
        status, _payload = self._rpc(
            "author-token",
            "record_review_merge",
            {
                "review_id": rid1,
                "merge_sha": "m" * 40,
                "current_target_sha": "c" * 40,
            },
        )
        self.assertEqual(status, 403)
        self.assertEqual(self._review_status(rid1), "approved")
        status, _payload = self._rpc(
            "author-token",
            "record_review_merge",
            {
                "review_id": rid1,
                "merge_sha": "m" * 40,
                "current_target_sha": "c" * 40,
                "actor_id": "reviewer",
            },
        )
        self.assertEqual(status, 403)
        status, _payload = self._rpc(
            "reviewer-token",
            "record_review_merge",
            {
                "review_id": rid1,
                "merge_sha": "m" * 40,
                "current_target_sha": "9" * 40,
            },
        )
        self.assertEqual(status, 400)
        self.assertEqual(self._review_status(rid1), "invalidated")
        status, _payload = self._rpc(
            "reviewer-token",
            "record_review_merge",
            {
                "review_id": rid2,
                "merge_sha": "m" * 40,
                "current_target_sha": "c" * 40,
            },
        )
        self.assertEqual(status, 200)
        self.assertEqual(self._review_status(rid2), "merged")


if __name__ == "__main__":
    unittest.main()

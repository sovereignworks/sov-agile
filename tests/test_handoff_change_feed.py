"""Real PG17 + HTTP + MCP + observation-only doorbell tests for Agent Inbox change feed."""
import http.client
import json
import os
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from uuid import uuid4

from sov_agile import db, migrator
from sov_agile.cli import DEFAULT_MIGRATIONS
from sov_agile.doorbell import confirm_event, load_state, poll_once
from sov_agile.server import create_server
from sov_agile.store import AgileStore

DSN = os.environ.get("SOV_AGILE_TEST_DSN")


@unittest.skipUnless(DSN, "SOV_AGILE_TEST_DSN is not set")
class TestHandoffChangeFeedAndDoorbell(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with db.connect(DSN) as conn:
            row = conn.execute("SELECT to_regclass('public.principals') AS reg").fetchone()
            conn.commit()
            has_principals = bool(row and row["reg"])
            if not has_principals or (DEFAULT_MIGRATIONS / "0003_agent_handoffs_changes_idx.sql").is_file():
                migrator.migrate(conn, DEFAULT_MIGRATIONS)

    def setUp(self):
        sfx = uuid4().hex[:8]
        self.sfx = sfx
        self.mark = f"mark-{sfx}"
        self.neon = f"neon-{sfx}"
        self.helm = f"Helm-{sfx}"
        self.other = f"other-{sfx}"
        self.tokens = {
            f"tok-mark-{sfx}": {"principal": self.mark, "scope": "human"},
            f"tok-neon-{sfx}": {"principal": self.neon, "scope": "factory"},
            f"tok-helm-{sfx}": {"principal": self.helm, "scope": "factory"},
            f"tok-other-{sfx}": {"principal": self.other, "scope": "factory"},
        }
        self.mark_tok, self.neon_tok, self.helm_tok, self.other_tok = self.tokens.keys()
        self.store = AgileStore(DSN)
        self.store.upsert_principal(self.mark, "human", "Mark")
        self.store.upsert_principal(self.neon, "agent", "Neon", model_family="google")
        self.store.upsert_principal(self.helm, "service", "Helm")
        self.store.upsert_principal(self.other, "agent", "Other", model_family="openai")
        self.srv = create_server(self.store, self.tokens, host="127.0.0.1", port=0)
        self.port = self.srv.server_address[1]
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.addCleanup(self.srv.server_close)
        self.addCleanup(self.srv.shutdown)

    def _rpc(self, token, op, args):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        headers = {"Content-Type": "application/json"}
        if token is not None:
            headers["Authorization"] = f"Bearer {token}"
        payload = json.dumps({"schema_version": 1, "op": op, "args": args}).encode("utf-8")
        try:
            conn.request("POST", "/v1/rpc", body=payload, headers=headers)
            resp = conn.getresponse()
            return resp.status, json.loads(resp.read().decode("utf-8"))
        finally:
            conn.close()

    def _mcp(self, token, name, arguments):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        if token is not None:
            headers["Authorization"] = f"Bearer {token}"
        payload = json.dumps({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        }).encode("utf-8")
        try:
            conn.request("POST", "/mcp", body=payload, headers=headers)
            resp = conn.getresponse()
            return resp.status, json.loads(resp.read().decode("utf-8"))
        finally:
            conn.close()

    def test_change_feed_pagination_tiebreak_reply_updates_and_isolation(self):
        ref = f"cf-{self.sfx}"
        # 1. Seed 2 direct handoffs (neon -> Helm) + 1 broadcast (neon -> all)
        st, r1 = self._rpc(self.neon_tok, "post_handoff", {
            "recipient": self.helm, "topic": "First", "body": "One", "ref_id": ref,
        })
        self.assertEqual(st, 200)
        h1 = r1["result"]
        st, r2 = self._rpc(self.neon_tok, "post_handoff", {
            "recipient": self.helm, "topic": "Second", "body": "Two", "ref_id": ref,
        })
        self.assertEqual(st, 200)
        h2 = r2["result"]
        st, rb = self._rpc(self.neon_tok, "post_handoff", {
            "recipient": "all", "topic": "Broadcast", "body": "All", "ref_id": ref,
        })
        self.assertEqual(st, 200)
        hb = rb["result"]

        # Force identical change_xid (same TX) on h1 & h2 to prove (change_xid, id) tiebreak pagination
        with db.connect(DSN) as conn:
            conn.execute(
                "UPDATE agent_handoffs SET updated_at = %s WHERE id IN (%s, %s)",
                (h1["updated_at"], h1["id"], h2["id"]),
            )
            conn.commit()

        # 2. Helm paginates with limit=1, include_broadcasts=False, exclude_self_actions=True
        seen_ids = []
        cursor = None
        for _ in range(5):
            args = {"include_broadcasts": False, "exclude_self_actions": True, "limit": 1}
            if cursor:
                args["after_xid"] = cursor["after_xid"]
                args["after_id"] = cursor["after_id"]
            st, page_resp = self._rpc(self.helm_tok, "list_handoff_changes", args)
            self.assertEqual(st, 200, page_resp)
            res = page_resp["result"]
            seen_ids.extend(item["id"] for item in res["items"])
            cursor = res["next_cursor"]
            if not res["has_more"]:
                break
        self.assertEqual(seen_ids, sorted([h1["id"], h2["id"]]))
        self.assertNotIn(hb["id"], seen_ids)

        # 3. Other cannot snoop private neon->Helm changes;
        #    also reply to a broadcast originally sent by Neon is excluded when include_broadcasts=False
        st, _ = self._rpc(self.helm_tok, "reply_handoff", {
            "handoff_id": hb["id"], "reply_text": "Broadcast reply", "status": "replied",
        })
        self.assertEqual(st, 200)
        st, other_resp = self._rpc(self.other_tok, "list_handoff_changes", {
            "include_broadcasts": False, "exclude_self_actions": True,
        })
        self.assertEqual(st, 200)
        self.assertEqual(other_resp["result"]["items"], [])

        # 4. Neon excludes its own sends AND broadcast replies when include_broadcasts=False -> empty
        st, neon_empty = self._rpc(self.neon_tok, "list_handoff_changes", {
            "include_broadcasts": False, "exclude_self_actions": True,
        })
        self.assertEqual(st, 200)
        self.assertEqual(neon_empty["result"]["items"], [])

        # 5. Helm replies to h1 -> updated_at strictly advances; Neon now sees h1 via MCP!
        st, rep = self._rpc(self.helm_tok, "reply_handoff", {
            "handoff_id": h1["id"], "reply_text": "Acked by Helm", "status": "replied",
        })
        self.assertEqual(st, 200)
        self.assertGreater(rep["result"]["updated_at"], h1["updated_at"])

        st, mcp_resp = self._mcp(self.neon_tok, "list_handoff_changes", {
            "include_broadcasts": False, "exclude_self_actions": True,
        })
        self.assertEqual(st, 200)
        self.assertIn("result", mcp_resp)
        self.assertFalse(mcp_resp["result"].get("isError"), mcp_resp)
        parsed = json.loads(mcp_resp["result"]["content"][0]["text"])["result"]
        self.assertEqual([i["id"] for i in parsed["items"]], [h1["id"]])
        self.assertEqual(parsed["items"][0]["replied_by"], self.helm)

        # 6. Validation & fail-closed unauthenticated rejection (403 on both /v1/rpc and /mcp)
        st, _ = self._rpc(self.helm_tok, "list_handoff_changes", {"after_id": h1["id"]})
        self.assertEqual(st, 400)
        st, _ = self._rpc(self.helm_tok, "list_handoff_changes", {
            "since_updated_at": h1["updated_at"], "after_id": h1["id"],
        })
        self.assertEqual(st, 400)
        st, _ = self._rpc(self.helm_tok, "list_handoff_changes", {"since_updated_at": "2026-12-13T15:00:00"})
        self.assertEqual(st, 400)

        unauth_srv = create_server(self.store, {}, host="127.0.0.1", port=0, allow_unauthenticated=True)
        uport = unauth_srv.server_address[1]
        threading.Thread(target=unauth_srv.serve_forever, daemon=True).start()
        self.addCleanup(unauth_srv.server_close)
        self.addCleanup(unauth_srv.shutdown)
        for path, body in (
            ("/v1/rpc", {"schema_version": 1, "op": "list_handoff_changes", "args": {}}),
            ("/mcp", {"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {"name": "list_handoff_changes", "arguments": {}}}),
        ):
            c = http.client.HTTPConnection("127.0.0.1", uport, timeout=10)
            try:
                c.request("POST", path, body=json.dumps(body).encode("utf-8"), headers={"Content-Type": "application/json"})
                r = c.getresponse()
                r.read()
                self.assertEqual(r.status, 403, f"unauthenticated {path} must 403")
            finally:
                c.close()

    def test_doorbell_poller_observed_queued_confirmed_and_no_reply_loop(self):
        ref = f"db-{self.sfx}"
        st, r1 = self._rpc(self.neon_tok, "post_handoff", {
            "recipient": self.helm, "topic": "$(evil)", "body": "; rm -rf /", "ref_id": ref,
        })
        self.assertEqual(st, 200)
        h1 = r1["result"]
        base_url = f"http://127.0.0.1:{self.port}"
        notified = []

        with tempfile.TemporaryDirectory(prefix="sov-doorbell-test-") as td:
            state_path = Path(td) / "helm_doorbell.json"
            out1 = poll_once(base_url, self.helm_tok, state_path, notifier=lambda m: (notified.append(m), 0)[1])
            self.assertEqual(len(out1["observed"]), 1)
            self.assertEqual(len(out1["queued"]), 1)
            key = out1["observed"][0]
            self.assertNotIn("body", notified[0])
            self.assertNotIn("topic", notified[0])
            self.assertEqual(notified[0]["id"], h1["id"])

            # Second poll with no changes is a clean no-op
            out2 = poll_once(base_url, self.helm_tok, state_path, notifier=lambda m: (notified.append(m), 0)[1])
            self.assertEqual(out2["observed"], [])
            self.assertEqual(out2["queued"], [])

            # Confirm state stays distinct and survives concurrent confirm during notifier
            st2, r2 = self._rpc(self.neon_tok, "post_handoff", {
                "recipient": self.helm, "topic": "Second", "body": "Body", "ref_id": ref,
            })
            self.assertEqual(st2, 200)
            h2 = r2["result"]

            def _notify_and_confirm(meta):
                notified.append(meta)
                confirm_event(state_path, f"{meta['id']}@{meta['updated_at']}")
                return 0

            out3 = poll_once(base_url, self.helm_tok, state_path, notifier=_notify_and_confirm)
            self.assertEqual(len(out3["observed"]), 1)
            key2 = out3["observed"][0]
            self.assertEqual(h2["id"], notified[-1]["id"])
            confirm_event(state_path, key)
            st_doc = load_state(state_path)
            self.assertIn(key, st_doc["observed"])
            self.assertIn(key, st_doc["queued"])
            self.assertIn(key, st_doc["confirmed"])
            self.assertIn(key2, st_doc["confirmed"])
            self.assertIn(key2, st_doc["queued"])

            # Non-loopback non-ts.net URL rejected fail-closed
            with self.assertRaises(PermissionError):
                poll_once("https://evil.example.com", self.helm_tok, state_path)

    def test_concurrent_out_of_order_commit_never_misses_handoff(self):
        ref = f"ooo-{self.sfx}"
        hid_a = f"ooo-a-{self.sfx}"
        # Open TX A, insert handoff A, do NOT commit yet
        conn_a = db.connect(DSN)
        self.addCleanup(conn_a.close)
        conn_a.execute(
            "INSERT INTO agent_handoffs (id, sender_id, recipient, topic, body, ref_id) "
            "VALUES (%s, %s, %s, 'TX A', 'Uncommitted first', %s)",
            (hid_a, self.neon, self.helm, ref),
        )
        # Commit handoff B via normal RPC while TX A is still open
        st, rb = self._rpc(self.neon_tok, "post_handoff", {
            "recipient": self.helm, "topic": "TX B", "body": "Committed second", "ref_id": ref,
        })
        self.assertEqual(st, 200)
        hid_b = rb["result"]["id"]

        # Poll while TX A is open: cursor must NOT skip past uncommitted TX A
        st, mid = self._rpc(self.helm_tok, "list_handoff_changes", {
            "include_broadcasts": False, "exclude_self_actions": True,
        })
        self.assertEqual(st, 200)
        mid_ids = [i["id"] for i in mid["result"]["items"]]
        cursor = mid["result"]["next_cursor"]

        # Now commit TX A and resume from cursor -> BOTH A and B must have been delivered
        conn_a.commit()
        args = {"include_broadcasts": False, "exclude_self_actions": True}
        if cursor:
            args["after_xid"] = cursor["after_xid"]
            if cursor.get("after_id"):
                args["after_id"] = cursor["after_id"]
        st, after = self._rpc(self.helm_tok, "list_handoff_changes", args)
        self.assertEqual(st, 200)
        delivered = set(mid_ids) | {i["id"] for i in after["result"]["items"]}
        self.assertIn(hid_a, delivered)
        self.assertIn(hid_b, delivered)

        # Mirror-image ordering: TX X allocates older xid, TX C holds middle xid open,
        # TX Y commits younger xid FIRST (earlier timestamp), then TX X inserts/commits (later timestamp)
        hid_x = f"mir-x-{self.sfx}"
        hid_y = f"mir-y-{self.sfx}"
        conn_x = db.connect(DSN)
        conn_c = db.connect(DSN)
        self.addCleanup(conn_x.close)
        self.addCleanup(conn_c.close)
        conn_x.execute("SELECT pg_current_xact_id()")
        conn_c.execute("SELECT pg_current_xact_id()")
        # TX Y inserts and commits first (earlier updated_at, larger xid)
        with db.connect(DSN) as conn_y:
            conn_y.execute(
                "INSERT INTO agent_handoffs (id, sender_id, recipient, topic, body, ref_id) "
                "VALUES (%s, %s, %s, 'Mirror Y', 'Younger xid earlier ts', %s)",
                (hid_y, self.neon, self.helm, ref),
            )
            conn_y.commit()
        # TX X inserts and commits second (later updated_at, smaller xid) while TX C stays open
        conn_x.execute(
            "INSERT INTO agent_handoffs (id, sender_id, recipient, topic, body, ref_id) "
            "VALUES (%s, %s, %s, 'Mirror X', 'Older xid later ts', %s)",
            (hid_x, self.neon, self.helm, ref),
        )
        conn_x.commit()

        # Poll while TX C is open: sees Mirror X (xid < C), holds back Mirror Y (xid > C)
        cur2 = after["result"]["next_cursor"]
        p1_args = {"include_broadcasts": False, "exclude_self_actions": True}
        if cur2:
            p1_args["after_xid"] = cur2["after_xid"]
            if cur2.get("after_id"):
                p1_args["after_id"] = cur2["after_id"]
        st, p1 = self._rpc(self.helm_tok, "list_handoff_changes", p1_args)
        self.assertEqual(st, 200)
        p1_ids = [i["id"] for i in p1["result"]["items"]]
        self.assertIn(hid_x, p1_ids)
        self.assertNotIn(hid_y, p1_ids)

        # Commit TX C and resume from p1's cursor -> MUST deliver Mirror Y (never skipped!)
        conn_c.commit()
        cur3 = p1["result"]["next_cursor"]
        st, p2 = self._rpc(self.helm_tok, "list_handoff_changes", {
            "include_broadcasts": False,
            "exclude_self_actions": True,
            "after_xid": cur3["after_xid"],
            "after_id": cur3["after_id"],
        })
        self.assertEqual(st, 200)
        p2_ids = [i["id"] for i in p2["result"]["items"]]
        self.assertIn(hid_y, p2_ids)

        # Preserve since_updated_at cutoff across next_cursor pagination even when
        # an older-timestamp row has a larger xid than a newer-timestamp row
        hid_cut_a = f"cut-a-{self.sfx}"
        hid_cut_b = f"cut-b-{self.sfx}"
        hid_cut_c = f"cut-c-{self.sfx}"
        conn_ca = db.connect(DSN)
        self.addCleanup(conn_ca.close)
        conn_ca.execute("SELECT pg_current_xact_id()")
        with db.connect(DSN) as conn_cb:
            row_b = conn_cb.execute(
                "INSERT INTO agent_handoffs (id, sender_id, recipient, topic, body, ref_id) "
                "VALUES (%s, %s, %s, 'Cut B', 'Before cutoff', %s) RETURNING updated_at",
                (hid_cut_b, self.neon, self.helm, ref),
            ).fetchone()
            conn_cb.commit()
            cutoff_ts = row_b["updated_at"].isoformat()
        conn_ca.execute(
            "INSERT INTO agent_handoffs (id, sender_id, recipient, topic, body, ref_id) "
            "VALUES (%s, %s, %s, 'Cut A', 'After cutoff smaller xid', %s)",
            (hid_cut_a, self.neon, self.helm, ref),
        )
        conn_ca.commit()
        with db.connect(DSN) as conn_cc:
            conn_cc.execute(
                "INSERT INTO agent_handoffs (id, sender_id, recipient, topic, body, ref_id) "
                "VALUES (%s, %s, %s, 'Cut C', 'After cutoff larger xid', %s)",
                (hid_cut_c, self.neon, self.helm, ref),
            )
            conn_cc.commit()

        cut_seen = []
        cur_cut = {"since_updated_at": cutoff_ts}
        for _ in range(5):
            st, pr = self._rpc(self.helm_tok, "list_handoff_changes", {
                "include_broadcasts": False, "exclude_self_actions": True, "limit": 1, **cur_cut,
            })
            self.assertEqual(st, 200, pr)
            res = pr["result"]
            cut_seen.extend(i["id"] for i in res["items"])
            cur_cut = res["next_cursor"] or {}
            if not res["has_more"]:
                break
        self.assertEqual(cut_seen, [hid_cut_a, hid_cut_c])
        self.assertNotIn(hid_cut_b, cut_seen)

    def test_doorbell_batches_five_messages_and_deduplicates_concurrent_pollers(self):
        from concurrent.futures import ThreadPoolExecutor
        import time

        ref = f"batch-{self.sfx}"
        posted_ids = []
        for idx in range(5):
            st, resp = self._rpc(self.neon_tok, "post_handoff", {
                "recipient": self.helm, "topic": f"Msg {idx}", "body": f"Body {idx}", "ref_id": ref,
            })
            self.assertEqual(st, 200)
            posted_ids.append(resp["result"]["id"])

        base_url = f"http://127.0.0.1:{self.port}"
        with tempfile.TemporaryDirectory(prefix="sov-doorbell-batch-") as td:
            state_path = Path(td) / "batch_state.json"
            deliveries = []
            barrier = threading.Barrier(2)

            def _slow_notifier(meta):
                time.sleep(0.15)
                deliveries.append(meta)
                return 0

            def _worker():
                barrier.wait(timeout=5)
                return poll_once(base_url, self.helm_tok, state_path, notifier=_slow_notifier)

            with ThreadPoolExecutor(max_workers=2) as pool:
                f1, f2 = pool.submit(_worker), pool.submit(_worker)
                f1.result(timeout=15)
                f2.result(timeout=15)
            self.assertEqual(len(deliveries), 1, f"expected 1 batched delivery, got {len(deliveries)}")
            self.assertEqual(deliveries[0]["count"], 5)
            self.assertEqual(set(deliveries[0]["ids"]), set(posted_ids))

            # Oversized backlog (>2,000 events) must not raise E2BIG in _run_notify_cmd:
            # env vars are bounded while full JSON metadata is delivered cleanly on stdin.
            from sov_agile.doorbell import _run_notify_cmd

            big_ids = [f"handoff-{i:04d}-abcdef0123456789" for i in range(2200)]
            big_keys = [f"{hid}@2026-12-13T16:00:00+00:00" for hid in big_ids]
            big_meta = {
                "id": big_ids[-1], "sender_id": "neon", "recipient": "helm",
                "replied_by": "", "status": "open", "ref_id": "big", "updated_at": "2026-12-13T16:00:00+00:00",
                "count": len(big_keys), "ids": big_ids, "keys": big_keys, "senders": ["neon"],
            }
            out_file = Path(td) / "big_out.json"
            probe = (
                "import json, os, sys; "
                "d = json.loads(sys.stdin.read()); "
                "open(sys.argv[1], 'w').write(json.dumps({"
                "'count': os.environ['SOV_HANDOFF_COUNT'], "
                "'trunc': os.environ['SOV_HANDOFF_TRUNCATED'], "
                "'env_keys': len(os.environ['SOV_HANDOFF_KEYS'].split(',')), "
                "'stdin_keys': len(d['keys'])}))"
            )
            rc = _run_notify_cmd([sys.executable, "-c", probe, str(out_file)], big_meta)
            self.assertEqual(rc, 0)
            res = json.loads(out_file.read_text(encoding="utf-8"))
            self.assertEqual(res, {"count": "2200", "trunc": "1", "env_keys": 50, "stdin_keys": 2200})

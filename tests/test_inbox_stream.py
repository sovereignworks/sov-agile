"""Real PG17 + HTTP tests for list_handoffs cursor, NOTIFY trigger, and SSE inbox stream."""
import http.client
import json
import os
import select
import socket
import threading
import time
import unittest
from uuid import uuid4

import psycopg
from psycopg.rows import dict_row

from sov_agile import db, migrator
from sov_agile.cli import DEFAULT_MIGRATIONS
from sov_agile.inbox_stream import NOTIFY_CHANNEL, PAGE_LIMIT, handle_inbox_stream
from sov_agile.server import SCOPE_OPS, _jsonable, create_server
from sov_agile.store import AgileStore

DSN = os.environ.get("SOV_AGILE_TEST_DSN")
RUNTIME_DSN = os.environ.get("SOV_AGILE_RUNTIME_DSN")


class _SSEClient:
    """Minimal non-buffered SSE reader over raw TCP socket for deterministic timeouts."""

    def __init__(self, port: int, path: str, headers: dict[str, str], timeout: float = 5.0):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        req_lines = [f"GET {path} HTTP/1.1", f"Host: 127.0.0.1:{port}"]
        for key, value in headers.items():
            req_lines.append(f"{key}: {value}")
        req_lines.extend(["", ""])
        self.sock.sendall("\r\n".join(req_lines).encode("ascii"))
        self._buf = b""
        while b"\r\n\r\n" not in self._buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise RuntimeError("unexpected_eof_before_headers")
            self._buf += chunk
        head, self._buf = self._buf.split(b"\r\n\r\n", 1)
        status_line = head.decode("ascii").split("\r\n", 1)[0]
        if " 200 " not in status_line:
            self.sock.close()
            raise RuntimeError(f"unexpected_sse_status: {status_line}")

    def _readline(self, deadline: float) -> str | None:
        while b"\n" not in self._buf:
            rem = deadline - time.monotonic()
            if rem <= 0:
                return None
            ready, _, _ = select.select([self.sock], [], [], rem)
            if not ready:
                return None
            chunk = self.sock.recv(16384)
            if not chunk:
                return None
            self._buf += chunk
        raw, self._buf = self._buf.split(b"\n", 1)
        return raw.decode("utf-8").rstrip("\r")

    def read_event(self, timeout: float = 3.0) -> dict | None:
        deadline = time.monotonic() + timeout
        event_id = None
        event_name = "message"
        data_lines: list[str] = []
        while True:
            line = self._readline(deadline)
            if line is None:
                return None
            if line.startswith(":"):
                continue
            if line == "":
                if data_lines or event_id is not None:
                    raw_data = "\n".join(data_lines)
                    return {
                        "id": event_id,
                        "event": event_name,
                        "data": json.loads(raw_data) if raw_data else None,
                    }
                continue
            field, _, value = line.partition(":")
            value = value.lstrip(" ")
            if field == "id":
                event_id = value
            elif field == "event":
                event_name = value
            elif field == "data":
                data_lines.append(value)

    def close(self) -> None:
        self.sock.close()


class _FakeHandler:
    def __init__(self, path: str, headers=None):
        self.path = path
        self.headers = headers or _EmptyHeaders()
        self.status = None
        self.payload = None

    def _send(self, status, payload):
        self.status = status
        self.payload = payload


class _EmptyHeaders:
    def get_all(self, name, default=None):
        return [] if default is None else default


class TestInboxStreamUnit(unittest.TestCase):
    def test_non_pg_store_fails_closed_with_503(self):
        class _DummyStore:
            _source = object()

            @staticmethod
            def _parse_cursor_xid(raw: str) -> str:
                return raw

        handler = _FakeHandler("/v1/inbox/stream")
        handle_inbox_stream(
            handler,
            _DummyStore(),
            principal_id="alice",
            scope="inbox_only",
            scope_ops=SCOPE_OPS,
            jsonable=_jsonable,
            stop_event=threading.Event(),
        )
        self.assertEqual(handler.status, 503)
        self.assertEqual(handler.payload, {"ok": False, "error": "stream_unavailable"})


@unittest.skipUnless(DSN, "SOV_AGILE_TEST_DSN is not set")
class TestInboxStreamPG17(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with db.connect(DSN) as conn:
            migrator.migrate(conn, DEFAULT_MIGRATIONS)

    def _start_server(self, dsn: str):
        store = AgileStore(dsn)
        srv = create_server(store, self.tokens, host="127.0.0.1", port=0)
        port = srv.server_address[1]
        thread = threading.Thread(target=srv.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 3.0)
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)
        return store, srv, port

    def setUp(self):
        sfx = uuid4().hex[:8]
        self.sfx = sfx
        self.mark = f"mark-{sfx}"
        self.alice = f"alice-{sfx}"
        self.bob = f"bob-{sfx}"
        self.carol = f"carol-{sfx}"
        self.tokens = {
            f"tok-mark-{sfx}": {"principal": self.mark, "scope": "human"},
            f"tok-alice-{sfx}": {"principal": self.alice, "scope": "inbox_only"},
            f"tok-bob-{sfx}": {"principal": self.bob, "scope": "inbox_only"},
            f"tok-carol-{sfx}": {"principal": self.carol, "scope": "factory"},
        }
        self.mark_tok, self.alice_tok, self.bob_tok, self.carol_tok = self.tokens.keys()
        admin_store = AgileStore(DSN)
        admin_store.upsert_principal(self.mark, "human", "Mark")
        admin_store.upsert_principal(self.alice, "agent", "Alice", model_family="google")
        admin_store.upsert_principal(self.bob, "agent", "Bob", model_family="openai")
        admin_store.upsert_principal(self.carol, "agent", "Carol", model_family="anthropic")
        self.store, self.srv, self.port = self._start_server(DSN)

    def _rpc(self, token: str, op: str, args: dict, port: int | None = None):
        target_port = self.port if port is None else port
        conn = http.client.HTTPConnection("127.0.0.1", target_port, timeout=10)
        headers = {"Content-Type": "application/json", "Authorization": f"Bearer {token}"}
        body = json.dumps({"schema_version": 1, "op": op, "args": args}).encode("utf-8")
        try:
            conn.request("POST", "/v1/rpc", body=body, headers=headers)
            resp = conn.getresponse()
            return resp.status, json.loads(resp.read().decode("utf-8"))
        finally:
            conn.close()

    def _get(self, path: str, headers: dict[str, str] | None = None, port: int | None = None):
        target_port = self.port if port is None else port
        conn = http.client.HTTPConnection("127.0.0.1", target_port, timeout=5)
        try:
            conn.request("GET", path, headers=headers or {})
            resp = conn.getresponse()
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw)
        finally:
            conn.close()

    def test_list_handoffs_since_change_xid_cursor_and_privacy(self):
        ref = f"cur-{self.sfx}"
        st, r1 = self._rpc(self.alice_tok, "post_handoff", {
            "recipient": self.bob, "topic": "One", "body": "Body one", "ref_id": ref,
        })
        self.assertEqual(st, 200)
        h1 = r1["result"]
        st, r2 = self._rpc(self.alice_tok, "post_handoff", {
            "recipient": self.bob, "topic": "Two", "body": "Body two", "ref_id": ref,
        })
        self.assertEqual(st, 200)
        h2 = r2["result"]

        # Ascending cursor replay from 0 scoped by ref_id
        st, res = self._rpc(self.bob_tok, "list_handoffs", {
            "ref_id": ref, "since_change_xid": "0",
        })
        self.assertEqual(st, 200)
        rows = res["result"]
        self.assertEqual([r["id"] for r in rows], [h1["id"], h2["id"]])
        self.assertIsInstance(rows[0]["change_xid"], str)

        # Incremental cursor strictly past h1 returns only h2
        st, res = self._rpc(self.bob_tok, "list_handoffs", {
            "ref_id": ref, "since_change_xid": h1["change_xid"],
        })
        self.assertEqual(st, 200)
        self.assertEqual([r["id"] for r in res["result"]], [h2["id"]])

        # Reply bumps change_xid of h1 so cursor past h2 sees updated h1
        st, rep = self._rpc(self.bob_tok, "reply_handoff", {
            "handoff_id": h1["id"], "reply_text": "Handled",
        })
        self.assertEqual(st, 200)
        h1_updated = rep["result"]
        st, res = self._rpc(self.alice_tok, "list_handoffs", {
            "ref_id": ref, "since_change_xid": h2["change_xid"],
        })
        self.assertEqual(st, 200)
        self.assertEqual([r["id"] for r in res["result"]], [h1["id"]])
        self.assertEqual(res["result"][0]["status"], "replied")
        self.assertEqual(res["result"][0]["change_xid"], h1_updated["change_xid"])

        # Carol cannot snoop Alice->Bob via since_change_xid
        st, res = self._rpc(self.carol_tok, "list_handoffs", {
            "ref_id": ref, "since_change_xid": "0",
        })
        self.assertEqual(st, 200)
        self.assertEqual(res["result"], [])

        # Human sees both rows in descending default order when cursor omitted
        st, res = self._rpc(self.mark_tok, "list_handoffs", {"ref_id": ref})
        self.assertEqual(st, 200)
        self.assertEqual([r["id"] for r in res["result"]], [h2["id"], h1["id"]])

        # Invalid cursor values fail closed with 400
        for bad in ("-1", "abc", "", " ", 123, True):
            st, err = self._rpc(self.bob_tok, "list_handoffs", {"since_change_xid": bad})
            self.assertEqual(st, 400, f"expected 400 for cursor={bad!r}, got {st} {err}")

    def test_notify_trigger_is_metadata_only_and_transactional(self):
        secret_topic = f"SECRET-TOPIC-{self.sfx}"
        secret_body = f"SECRET-BODY-{self.sfx}"
        secret_reply = f"SECRET-REPLY-{self.sfx}"
        listen_conn = psycopg.connect(DSN, autocommit=True, row_factory=dict_row)
        self.addCleanup(listen_conn.close)
        listen_conn.execute(f"LISTEN {NOTIFY_CHANNEL}")

        # Rolled-back insert must emit zero notifications
        with db.connect(DSN) as tx_conn:
            tx_conn.execute(
                "INSERT INTO agent_handoffs (id, sender_id, recipient, topic, body) "
                "VALUES (%s, %s, %s, %s, %s)",
                (f"rb-{self.sfx}", self.alice, self.bob, secret_topic, secret_body),
            )
            tx_conn.rollback()
        notes = list(listen_conn.notifies(timeout=0.2, stop_after=10))
        self.assertEqual(notes, [])

        # Committed insert + reply emit metadata-only payloads
        st, r1 = self._rpc(self.alice_tok, "post_handoff", {
            "recipient": self.bob, "topic": secret_topic, "body": secret_body,
        })
        self.assertEqual(st, 200)
        hid = r1["result"]["id"]
        st, r2 = self._rpc(self.bob_tok, "reply_handoff", {
            "handoff_id": hid, "reply_text": secret_reply,
        })
        self.assertEqual(st, 200)

        received = list(listen_conn.notifies(timeout=1.0, stop_after=2))
        self.assertEqual(len(received), 2)
        for note in received:
            self.assertNotIn(secret_topic, note.payload)
            self.assertNotIn(secret_body, note.payload)
            self.assertNotIn(secret_reply, note.payload)
            meta = json.loads(note.payload)
            self.assertEqual(
                set(meta.keys()),
                {"id", "recipient", "sender_id", "change_xid", "updated_at"},
            )
            self.assertEqual(meta["id"], hid)
            self.assertEqual(meta["recipient"], self.bob)
            self.assertEqual(meta["sender_id"], self.alice)
        self.assertEqual(json.loads(received[1].payload)["change_xid"], r2["result"]["change_xid"])

    def test_sse_auth_and_validation(self):
        # Unauthenticated -> 401
        st, _ = self._get(f"/v1/inbox/stream?recipient={self.bob}")
        self.assertEqual(st, 401)
        # Cross-recipient non-human -> 403
        st, _ = self._get(
            f"/v1/inbox/stream?recipient={self.bob}",
            headers={"Authorization": f"Bearer {self.carol_tok}"},
        )
        self.assertEqual(st, 403)
        # Malformed cursors / unknown or duplicate params -> 400
        bad_paths = [
            f"/v1/inbox/stream?recipient={self.bob}&since_change_xid=notanumber",
            f"/v1/inbox/stream?recipient={self.bob}&since_change_xid=-5",
            f"/v1/inbox/stream?recipient={self.bob}&unknown=1",
            f"/v1/inbox/stream?recipient={self.bob}&recipient={self.carol}",
            f"/v1/inbox/stream?recipient={self.bob}&include_broadcasts=maybe",
            "/v1/inbox/stream?recipient=bad!",
            f"/v1/inbox/stream?recipient={self.bob}&since_change_xid=123:",
            f"/v1/inbox/stream?recipient={self.bob}&since_change_xid=123:a:b",
            f"/v1/inbox/stream?recipient={self.bob}&since_change_xid=123:bad!",
            f"/v1/inbox/stream?recipient={self.bob}&since_change_xid=:abc",
        ]
        for path in bad_paths:
            st, _ = self._get(path, headers={"Authorization": f"Bearer {self.bob_tok}"})
            self.assertEqual(st, 400, f"expected 400 for {path}")
        # Malformed Last-Event-ID -> 400
        st, _ = self._get(
            f"/v1/inbox/stream?recipient={self.bob}",
            headers={"Authorization": f"Bearer {self.bob_tok}", "Last-Event-ID": "bad"},
        )
        self.assertEqual(st, 400)

    def test_sse_live_delivery_isolation_reply_and_last_event_id_resume(self):
        ref = f"sse-{self.sfx}"
        bob_stream = _SSEClient(
            self.port,
            f"/v1/inbox/stream?recipient={self.bob}",
            {"Authorization": f"Bearer {self.bob_tok}"},
        )
        self.addCleanup(bob_stream.close)
        carol_stream = _SSEClient(
            self.port,
            f"/v1/inbox/stream?recipient={self.carol}",
            {"Authorization": f"Bearer {self.carol_tok}"},
        )
        self.addCleanup(carol_stream.close)
        alice_stream = _SSEClient(
            self.port,
            f"/v1/inbox/stream?recipient={self.alice}&include_sent=true&exclude_self_actions=true",
            {"Authorization": f"Bearer {self.alice_tok}"},
        )
        self.addCleanup(alice_stream.close)
        mark_stream = _SSEClient(
            self.port,
            f"/v1/inbox/stream?recipient={self.bob}&include_broadcasts=false",
            {"Authorization": f"Bearer {self.mark_tok}"},
        )
        self.addCleanup(mark_stream.close)

        for stream in (bob_stream, carol_stream, alice_stream, mark_stream):
            ready = stream.read_event(timeout=2.0)
            self.assertIsNotNone(ready)
            self.assertEqual(ready["event"], "ready")

        # Post Alice -> Bob and measure live SSE delivery (< 1s)
        t0 = time.monotonic()
        st, r1 = self._rpc(self.alice_tok, "post_handoff", {
            "recipient": self.bob, "topic": "Ping", "body": "Urgent", "ref_id": ref,
        })
        self.assertEqual(st, 200)
        h1 = r1["result"]

        ev_bob = bob_stream.read_event(timeout=1.0)
        latency = time.monotonic() - t0
        self.assertIsNotNone(ev_bob)
        self.assertLess(latency, 1.0)
        self.assertEqual(ev_bob["event"], "handoff")
        self.assertEqual(ev_bob["id"], f"{h1['change_xid']}:{h1['id']}")
        self.assertEqual(ev_bob["data"]["id"], h1["id"])

        # Human subscribed to Bob also sees it
        ev_mark = mark_stream.read_event(timeout=1.0)
        self.assertIsNotNone(ev_mark)
        self.assertEqual(ev_mark["data"]["id"], h1["id"])

        # Bob replies -> Alice (include_sent=true&exclude_self_actions=true) receives reply, not her own post
        st, rep = self._rpc(self.bob_tok, "reply_handoff", {
            "handoff_id": h1["id"], "reply_text": "On it",
        })
        self.assertEqual(st, 200)
        h1_rep = rep["result"]

        ev_alice = alice_stream.read_event(timeout=1.0)
        self.assertIsNotNone(ev_alice)
        self.assertEqual(ev_alice["event"], "handoff")
        self.assertEqual(ev_alice["data"]["id"], h1["id"])
        self.assertEqual(ev_alice["data"]["status"], "replied")
        self.assertEqual(ev_alice["id"], f"{h1_rep['change_xid']}:{h1['id']}")

        # Carol receives ONLY Carol's message, never Alice->Bob
        st, rc = self._rpc(self.alice_tok, "post_handoff", {
            "recipient": self.carol, "topic": "Carol only", "body": "Hi", "ref_id": ref,
        })
        self.assertEqual(st, 200)
        ev_carol = carol_stream.read_event(timeout=1.0)
        self.assertIsNotNone(ev_carol)
        self.assertEqual(ev_carol["data"]["id"], rc["result"]["id"])

        # Last-Event-ID takes precedence over since_change_xid=0 and replays strictly newer updates
        st, r2 = self._rpc(self.alice_tok, "post_handoff", {
            "recipient": self.bob, "topic": "After disconnect", "body": "Missed", "ref_id": ref,
        })
        self.assertEqual(st, 200)
        h2 = r2["result"]
        resume = _SSEClient(
            self.port,
            f"/v1/inbox/stream?recipient={self.bob}&since_change_xid=0",
            {
                "Authorization": f"Bearer {self.bob_tok}",
                "Last-Event-ID": f"{h1_rep['change_xid']}:{h1['id']}",
            },
        )
        self.addCleanup(resume.close)
        ev_resume = resume.read_event(timeout=1.0)
        self.assertIsNotNone(ev_resume)
        self.assertEqual(ev_resume["event"], "handoff")
        self.assertEqual(ev_resume["data"]["id"], h2["id"])
        ev_ready = resume.read_event(timeout=1.0)
        self.assertIsNotNone(ev_ready)
        self.assertEqual(ev_ready["event"], "ready")
        self.assertEqual(ev_ready["id"], f"{h2['change_xid']}:{h2['id']}")

    def test_sse_mid_tx_disconnect_same_xid_page_and_out_of_order_commit(self):
        # 1. Mid-transaction disconnect: 2 rows share one change_xid
        id_a, id_b = f"tx-{self.sfx}-a", f"tx-{self.sfx}-b"
        with db.connect(DSN) as conn:
            conn.execute(
                "INSERT INTO agent_handoffs (id, sender_id, recipient, topic, body) "
                "VALUES (%s, %s, %s, 'A', 'Body A'), (%s, %s, %s, 'B', 'Body B')",
                (id_a, self.alice, self.bob, id_b, self.alice, self.bob),
            )
            shared_xid = str(conn.execute(
                "SELECT change_xid::text AS x FROM agent_handoffs WHERE id = %s", (id_a,)
            ).fetchone()["x"])
            conn.commit()
        s1 = _SSEClient(
            self.port,
            f"/v1/inbox/stream?recipient={self.bob}&since_change_xid=0&include_broadcasts=false",
            {"Authorization": f"Bearer {self.bob_tok}"},
        )
        ev1 = s1.read_event(timeout=1.0)
        s1.close()
        self.assertIsNotNone(ev1)
        self.assertEqual(ev1["data"]["id"], id_a)
        self.assertEqual(ev1["id"], f"{shared_xid}:{id_a}")
        s2 = _SSEClient(
            self.port,
            f"/v1/inbox/stream?recipient={self.bob}&since_change_xid=0&include_broadcasts=false",
            {"Authorization": f"Bearer {self.bob_tok}", "Last-Event-ID": ev1["id"]},
        )
        self.addCleanup(s2.close)
        ev2 = s2.read_event(timeout=1.0)
        self.assertIsNotNone(ev2)
        self.assertEqual(ev2["data"]["id"], id_b)
        self.assertEqual(s2.read_event(timeout=1.0)["event"], "ready")
        # list_handoffs composite cursor matches and rejects orphan after_id
        st, res = self._rpc(self.bob_tok, "list_handoffs", {
            "since_change_xid": shared_xid, "after_id": id_a, "recipient": self.bob,
        })
        self.assertEqual(st, 200)
        self.assertEqual([r["id"] for r in res["result"]], [id_b])
        st, _ = self._rpc(self.bob_tok, "list_handoffs", {"after_id": id_a})
        self.assertEqual(st, 400)

        # 2. Same-XID page boundary (PAGE_LIMIT + 3 rows in one TX) vs list_handoff_changes
        total = PAGE_LIMIT + 3
        with db.connect(DSN) as conn:
            for i in range(total):
                conn.execute(
                    "INSERT INTO agent_handoffs (id, sender_id, recipient, topic, body) "
                    "VALUES (%s, %s, %s, 'P', 'Body')",
                    (f"pg-{self.sfx}-{i:03d}", self.alice, self.bob),
                )
            conn.commit()
        _, feed = self._rpc(self.bob_tok, "list_handoff_changes", {
            "after_xid": shared_xid, "after_id": id_b, "include_broadcasts": False, "limit": 200,
        })
        expected_ids = [r["id"] for r in feed["result"]["items"]]
        self.assertEqual(len(expected_ids), total)
        sp = _SSEClient(
            self.port,
            f"/v1/inbox/stream?recipient={self.bob}&since_change_xid={shared_xid}:{id_b}&include_broadcasts=false",
            {"Authorization": f"Bearer {self.bob_tok}"},
        )
        self.addCleanup(sp.close)
        got_ids = []
        while True:
            ev = sp.read_event(timeout=2.0)
            self.assertIsNotNone(ev)
            if ev["event"] == "ready":
                break
            got_ids.append(ev["data"]["id"])
        self.assertEqual(got_ids, expected_ids)

        # 3. Out-of-order commit: older TX uncommitted when newer TX commits
        live = _SSEClient(
            self.port,
            f"/v1/inbox/stream?recipient={self.bob}&include_broadcasts=false",
            {"Authorization": f"Bearer {self.bob_tok}"},
        )
        self.addCleanup(live.close)
        self.assertEqual(live.read_event(timeout=2.0)["event"], "ready")
        id_old, id_new = f"ooo-{self.sfx}-old", f"ooo-{self.sfx}-new"
        tx_old = db.connect(DSN)
        self.addCleanup(tx_old.close)
        tx_old.execute(
            "INSERT INTO agent_handoffs (id, sender_id, recipient, topic, body) "
            "VALUES (%s, %s, %s, 'Old', 'First')", (id_old, self.alice, self.bob),
        )
        with db.connect(DSN) as tx_new:
            tx_new.execute(
                "INSERT INTO agent_handoffs (id, sender_id, recipient, topic, body) "
                "VALUES (%s, %s, %s, 'New', 'Second')", (id_new, self.alice, self.bob),
            )
            tx_new.commit()
        self.assertIsNone(live.read_event(timeout=0.35))
        tx_old.commit()
        first = live.read_event(timeout=2.0)
        second = live.read_event(timeout=2.0)
        self.assertIsNotNone(first)
        self.assertIsNotNone(second)
        self.assertEqual([first["data"]["id"], second["data"]["id"]], [id_old, id_new])

    @unittest.skipUnless(RUNTIME_DSN, "SOV_AGILE_RUNTIME_DSN is not set")
    def test_sse_works_under_least_privilege_runtime_role(self):
        _, _, rt_port = self._start_server(RUNTIME_DSN)
        stream = _SSEClient(
            rt_port,
            f"/v1/inbox/stream?recipient={self.bob}",
            {"Authorization": f"Bearer {self.bob_tok}"},
        )
        self.addCleanup(stream.close)
        ready = stream.read_event(timeout=2.0)
        self.assertIsNotNone(ready)
        self.assertEqual(ready["event"], "ready")
        st, posted = self._rpc(self.alice_tok, "post_handoff", {
            "recipient": self.bob, "topic": "Runtime role", "body": "OK",
        }, port=rt_port)
        self.assertEqual(st, 200)
        ev = stream.read_event(timeout=1.0)
        self.assertIsNotNone(ev)
        self.assertEqual(ev["event"], "handoff")
        self.assertEqual(ev["data"]["id"], posted["result"]["id"])

    def test_sse_reconnect_delivers_committed_row_above_xmin_after_rollback(self):
        # Save Bob's ready cursor, then disconnect.
        first = _SSEClient(
            self.port,
            f"/v1/inbox/stream?recipient={self.bob}&include_broadcasts=false",
            {"Authorization": f"Bearer {self.bob_tok}"},
        )
        ready = first.read_event(timeout=2.0)
        self.assertIsNotNone(ready)
        self.assertEqual(ready["event"], "ready")
        saved_cursor = ready["id"]
        first.close()

        # Open unrelated transaction that holds an XID (pinning snapshot xmin).
        blocker = db.connect(DSN)
        self.addCleanup(blocker.close)
        blocker.execute("SELECT pg_current_xact_id()").fetchone()

        # While Bob is offline and blocker remains open, Alice commits a handoff to Bob.
        st, posted = self._rpc(self.alice_tok, "post_handoff", {
            "recipient": self.bob, "topic": "Offline while xmin pinned", "body": "Must arrive",
        })
        self.assertEqual(st, 200)
        handoff_id = posted["result"]["id"]
        # Confirm list_handoffs sees the committed row immediately.
        st, listed = self._rpc(self.bob_tok, "list_handoffs", {"recipient": self.bob})
        self.assertEqual(st, 200)
        self.assertIn(handoff_id, [row["id"] for row in listed["result"]])

        # Reconnect with Last-Event-ID while blocker stays open and wait for ready.
        resume = _SSEClient(
            self.port,
            f"/v1/inbox/stream?recipient={self.bob}&include_broadcasts=false",
            {"Authorization": f"Bearer {self.bob_tok}", "Last-Event-ID": saved_cursor},
        )
        self.addCleanup(resume.close)
        resume_ready = resume.read_event(timeout=2.0)
        self.assertIsNotNone(resume_ready)
        self.assertEqual(resume_ready["event"], "ready")

        # Roll back the unrelated blocker transaction with NO additional notification.
        blocker.rollback()
        blocker.close()

        ev = resume.read_event(timeout=2.0)
        self.assertIsNotNone(ev)
        self.assertEqual(ev["event"], "handoff")
        self.assertEqual(ev["data"]["id"], handoff_id)
        self.assertIsNone(resume.read_event(timeout=0.45))

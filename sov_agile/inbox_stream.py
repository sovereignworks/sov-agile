"""Authenticated Server-Sent Events (SSE) stream for Agent Inbox updates."""
from __future__ import annotations

import json
import re
import select
import threading
import time
from contextlib import suppress
from urllib.parse import parse_qs, urlsplit

import psycopg
from psycopg.rows import dict_row

NOTIFY_CHANNEL = 'sov_agile_handoffs'
KEEPALIVE_SECONDS = 15.0
MAX_STREAM_SECONDS = 300.0
PENDING_CATCHUP_SECONDS = 0.25
PAGE_LIMIT = 100
_RECIPIENT_RE = re.compile(r'^[A-Za-z0-9][A-Za-z0-9._-]{1,63}$')
_CURSOR_ID_RE = re.compile(r'^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$')


def _parse_bool_param(query: dict[str, list[str]], name: str, default: bool) -> bool:
    values = query.get(name)
    if not values:
        return default
    if len(values) != 1:
        raise ValueError(f'duplicate_{name}')
    raw = values[0].strip().lower()
    if raw == 'true':
        return True
    if raw == 'false':
        return False
    raise ValueError(f'invalid_{name}')


def _parse_single_param(query: dict[str, list[str]], name: str) -> str | None:
    values = query.get(name)
    if not values:
        return None
    if len(values) != 1:
        raise ValueError(f'duplicate_{name}')
    raw = values[0].strip()
    if not raw:
        raise ValueError(f'invalid_{name}')
    return raw


def _parse_stream_cursor(raw: str, parse_xid) -> tuple[str, str | None]:
    """Parse '<xid>' or composite '<xid>:<id>' cursor strictly."""
    if not isinstance(raw, str):
        raise ValueError('invalid_cursor')  # noqa: TRY004
    text = raw.strip()
    if not text:
        raise ValueError('invalid_cursor')
    if ':' not in text:
        return parse_xid(text), None
    xid_part, sep, id_part = text.partition(':')
    if not sep or ':' in id_part or not _CURSOR_ID_RE.fullmatch(id_part):
        raise ValueError('invalid_cursor')
    return parse_xid(xid_part), id_part


def _format_cursor(xid: str, row_id: str | None) -> str:
    return f'{xid}:{row_id}' if row_id is not None else xid


def _parse_stream_params(raw_path: str, headers, principal_id: str, scope: str, parse_xid):
    parsed = urlsplit(raw_path)
    query = parse_qs(parsed.query, keep_blank_values=True)
    allowed_keys = {'recipient', 'since_change_xid', 'include_broadcasts', 'include_sent', 'exclude_self_actions'}
    if set(query) - allowed_keys:
        raise ValueError('unexpected_query_param')
    recipient = _parse_single_param(query, 'recipient')
    if recipient is None:
        recipient = principal_id
    elif not _RECIPIENT_RE.fullmatch(recipient):
        raise ValueError('invalid_recipient')
    if scope != 'human' and recipient != principal_id:
        raise PermissionError('cross_recipient_stream_forbidden')

    last_event_headers = headers.get_all('Last-Event-ID', [])
    if len(last_event_headers) > 1:
        raise ValueError('duplicate_last_event_id')
    last_event = last_event_headers[0].strip() if last_event_headers else ''
    query_cursor = _parse_single_param(query, 'since_change_xid')
    raw_cursor = last_event if last_event else query_cursor
    since_xid, after_id = _parse_stream_cursor(raw_cursor, parse_xid) if raw_cursor is not None else (None, None)

    return {
        'recipient': recipient,
        'since_xid': since_xid,
        'after_id': after_id,
        'include_broadcasts': _parse_bool_param(query, 'include_broadcasts', True),
        'include_sent': _parse_bool_param(query, 'include_sent', False),
        'exclude_self_actions': _parse_bool_param(query, 'exclude_self_actions', False),
    }


def _current_snapshot_xmin(conn) -> str:
    """Return pg_snapshot_xmin(pg_current_snapshot()) as decimal string."""
    row = conn.execute(
        'SELECT pg_snapshot_xmin(pg_current_snapshot())::text AS xmin'
    ).fetchone()
    return str(row['xmin']) if row and row['xmin'] is not None else '0'


def _scoped_filter_clauses(
    *,
    target_recipient: str,
    actor_id: str,
    include_broadcasts: bool,
    include_sent: bool,
    exclude_self_actions: bool,
    since_xid: str | None = None,
    after_id: str | None = None,
) -> tuple[list[str], list]:
    """Build shared recipient/visibility/cursor filter clauses for replay and catch-up queries."""
    clauses: list[str] = []
    params: list = []
    vis = ['recipient = %s']
    params.append(target_recipient)
    if include_sent:
        vis.append('sender_id = %s')
        params.append(target_recipient)
    if include_broadcasts:
        vis.append("recipient = 'all'")
    clauses.append(f"({' OR '.join(vis)})")
    if exclude_self_actions:
        clauses.append('COALESCE(replied_by, sender_id) <> %s')
        params.append(actor_id)
    if since_xid is not None:
        if after_id is not None:
            clauses.append('(change_xid, id) > (%s::text::xid8, %s)')
            params.extend((since_xid, after_id))
        else:
            clauses.append('change_xid > %s::text::xid8')
            params.append(since_xid)
    return clauses, params


def _initial_snapshot_and_pending(conn, params: dict, actor_id: str) -> tuple[str, int | None]:
    """Atomically return (floor_xid < xmin, optional committed scoped target_xid >= xmin)."""
    vis_clauses, vis_params = _scoped_filter_clauses(
        target_recipient=params['recipient'],
        actor_id=actor_id,
        include_broadcasts=params['include_broadcasts'],
        include_sent=params['include_sent'],
        exclude_self_actions=params['exclude_self_actions'],
    )
    scoped_sql = ' AND '.join(vis_clauses)
    row = conn.execute(
        "SELECT COALESCE(MAX(change_xid) FILTER (WHERE change_xid < pg_snapshot_xmin(pg_current_snapshot()))::text, '0') AS max_xid, "
        f'MAX(change_xid) FILTER (WHERE change_xid >= pg_snapshot_xmin(pg_current_snapshot()) AND {scoped_sql})::text AS pending_xid '
        'FROM agent_handoffs',
        tuple(vis_params),
    ).fetchone()
    floor_xid = str(row['max_xid']) if row and row['max_xid'] is not None else '0'
    raw_pending = row['pending_xid'] if row else None
    pending_xid = int(raw_pending) if raw_pending is not None else None
    return floor_xid, pending_xid


def _pending_target_above_xmin(
    conn,
    params: dict,
    actor_id: str,
    cursor_xid: str,
    cursor_id: str | None,
) -> int | None:
    """Return max change_xid of already-committed scoped rows at/above snapshot xmin past cursor."""
    scoped_clauses, scoped_params = _scoped_filter_clauses(
        target_recipient=params['recipient'],
        actor_id=actor_id,
        include_broadcasts=params['include_broadcasts'],
        include_sent=params['include_sent'],
        exclude_self_actions=params['exclude_self_actions'],
        since_xid=cursor_xid,
        after_id=cursor_id,
    )
    clauses = ['change_xid >= pg_snapshot_xmin(pg_current_snapshot())', *scoped_clauses]
    row = conn.execute(
        f"SELECT MAX(change_xid)::text AS pending_xid FROM agent_handoffs WHERE {' AND '.join(clauses)}",
        tuple(scoped_params),
    ).fetchone()
    raw_pending = row['pending_xid'] if row else None
    return int(raw_pending) if raw_pending is not None else None


def _fetch_batch(
    conn,
    *,
    target_recipient: str,
    actor_id: str,
    since_xid: str,
    after_id: str | None,
    include_broadcasts: bool,
    include_sent: bool,
    exclude_self_actions: bool,
    limit: int = PAGE_LIMIT,
) -> tuple[list[dict], bool]:
    """Fetch snapshot-safe handoff rows strictly past (since_xid, after_id)."""
    scoped_clauses, params = _scoped_filter_clauses(
        target_recipient=target_recipient,
        actor_id=actor_id,
        include_broadcasts=include_broadcasts,
        include_sent=include_sent,
        exclude_self_actions=exclude_self_actions,
        since_xid=since_xid,
        after_id=after_id,
    )
    clauses = ['change_xid < pg_snapshot_xmin(pg_current_snapshot())', *scoped_clauses]
    params.append(limit + 1)
    rows = conn.execute(
        f"SELECT * FROM agent_handoffs WHERE {' AND '.join(clauses)} "
        'ORDER BY change_xid ASC, id ASC LIMIT %s',
        tuple(params),
    ).fetchall()
    has_more = len(rows) > limit
    items = list(rows[:limit])
    for item in items:
        item['change_xid'] = str(item['change_xid'])
    return items, has_more


def _format_sse(event: str, data: dict, jsonable, *, event_id: str | None = None) -> bytes:
    lines = []
    if event_id is not None:
        lines.append(f'id: {event_id}')
    lines.append(f'event: {event}')
    encoded = json.dumps(jsonable(data), ensure_ascii=False, allow_nan=False)
    lines.append(f'data: {encoded}')
    return ('\n'.join(lines) + '\n\n').encode('utf-8')


def _notify_xid_hint(payload: str, params: dict) -> tuple[bool, int | None]:
    """Return (is_relevant, optional_xid_hint). Never trust payload content as output."""
    try:
        meta = json.loads(payload)
    except ValueError:
        return True, None
    if not isinstance(meta, dict):
        return True, None
    target = params['recipient']
    rec = meta.get('recipient')
    sender = meta.get('sender_id')
    relevant = (
        rec == target
        or (params['include_broadcasts'] and rec == 'all')
        or (params['include_sent'] and sender == target)
    )
    if not relevant:
        return False, None
    raw_xid = meta.get('change_xid')
    if isinstance(raw_xid, str) and raw_xid.isdigit():
        return True, int(raw_xid)
    return True, None


def _drain_changes(
    conn,
    handler,
    params: dict,
    actor_id: str,
    cursor_xid: str,
    cursor_id: str | None,
    jsonable,
) -> tuple[str, str | None]:
    while True:
        rows, has_more = _fetch_batch(
            conn,
            target_recipient=params['recipient'],
            actor_id=actor_id,
            since_xid=cursor_xid,
            after_id=cursor_id,
            include_broadcasts=params['include_broadcasts'],
            include_sent=params['include_sent'],
            exclude_self_actions=params['exclude_self_actions'],
        )
        for row in rows:
            cursor_xid = row['change_xid']
            cursor_id = row['id']
            handler.wfile.write(_format_sse(
                'handoff', row, jsonable, event_id=_format_cursor(cursor_xid, cursor_id)))
        if rows:
            handler.wfile.flush()
        if not has_more:
            return cursor_xid, cursor_id


def _drain_notifications(listen_conn, params: dict) -> tuple[bool, int | None]:
    """Return (relevant_seen, max_xid_hint) without blocking."""
    relevant = False
    max_hint: int | None = None
    for note in listen_conn.notifies(timeout=0, stop_after=256):
        is_rel, hint = _notify_xid_hint(note.payload, params)
        if is_rel:
            relevant = True
            if hint is not None:
                max_hint = hint if max_hint is None else max(max_hint, hint)
    return relevant, max_hint


def _wait_for_signal(listen_conn, stop_event: threading.Event, wait_s: float) -> bool:
    """Wait up to wait_s for PG notify readability or stop_event. Return True if notify ready."""
    deadline = time.monotonic() + max(0.0, wait_s)
    fd = listen_conn.fileno()
    while not stop_event.is_set():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        slice_s = min(remaining, 0.25)
        readable, _, _ = select.select([fd], [], [], slice_s)
        if readable:
            return True
    return False


def handle_inbox_stream(
    handler,
    store,
    *,
    principal_id: str | None,
    scope: str,
    scope_ops: dict,
    jsonable,
    stop_event: threading.Event,
    keepalive_seconds: float = KEEPALIVE_SECONDS,
    max_stream_seconds: float = MAX_STREAM_SECONDS,
) -> None:
    """Serve GET /v1/inbox/stream as authenticated Server-Sent Events."""
    if not principal_id:
        handler._send(401, {'ok': False, 'error': 'unauthorized'})
        return
    if 'list_handoffs' not in scope_ops.get(scope, frozenset()):
        handler._send(403, {'ok': False, 'error': 'forbidden'})
        return
    if not isinstance(getattr(store, '_source', None), str):
        handler._send(503, {'ok': False, 'error': 'stream_unavailable'})
        return
    try:
        params = _parse_stream_params(
            handler.path, handler.headers, principal_id, scope, store._parse_cursor_xid)
    except PermissionError:
        handler._send(403, {'ok': False, 'error': 'forbidden'})
        return
    except ValueError:
        handler._send(400, {'ok': False, 'error': 'invalid_request'})
        return

    listen_conn = None
    headers_sent = False
    try:
        listen_conn = psycopg.connect(
            store._source, autocommit=True, row_factory=dict_row, connect_timeout=5)
        # LISTEN before reading the initial snapshot to prevent missed events.
        listen_conn.execute(f'LISTEN {NOTIFY_CHANNEL}')
        if params['since_xid'] is None:
            cursor_xid, pending_target_xid = _initial_snapshot_and_pending(
                listen_conn, params, principal_id)
            cursor_id: str | None = None
            replay = False
        else:
            cursor_xid = params['since_xid']
            cursor_id = params['after_id']
            pending_target_xid = None
            replay = True

        handler.send_response(200)
        handler.send_header('Content-Type', 'text/event-stream; charset=utf-8')
        handler.send_header('Cache-Control', 'no-store')
        handler.send_header('X-Accel-Buffering', 'no')
        handler.send_header('Connection', 'close')
        handler.end_headers()
        headers_sent = True
        handler.close_connection = True

        if replay:
            pending_target_xid = _pending_target_above_xmin(
                listen_conn, params, principal_id, cursor_xid, cursor_id)
            xmin_before_replay = int(_current_snapshot_xmin(listen_conn))
            cursor_xid, cursor_id = _drain_changes(
                listen_conn, handler, params, principal_id, cursor_xid, cursor_id, jsonable)
            if pending_target_xid is not None and xmin_before_replay > pending_target_xid:
                pending_target_xid = None
        ready_cursor = _format_cursor(cursor_xid, cursor_id)
        handler.wfile.write(_format_sse(
            'ready',
            {
                'recipient': params['recipient'],
                'since_change_xid': cursor_xid,
                'after_id': cursor_id,
                'cursor': ready_cursor,
            },
            jsonable,
            event_id=ready_cursor,
        ))
        handler.wfile.flush()

        started = time.monotonic()
        last_send = started
        while not stop_event.is_set() and (time.monotonic() - started) < max_stream_seconds:
            wait_s = PENDING_CATCHUP_SECONDS if pending_target_xid is not None else keepalive_seconds
            _wait_for_signal(listen_conn, stop_event, wait_s)
            if stop_event.is_set():
                break
            relevant, hint = _drain_notifications(listen_conn, params)
            if hint is not None:
                pending_target_xid = hint if pending_target_xid is None else max(pending_target_xid, hint)
            if relevant or pending_target_xid is not None:
                xmin_before_drain = int(_current_snapshot_xmin(listen_conn))
                prev = (cursor_xid, cursor_id)
                cursor_xid, cursor_id = _drain_changes(
                    listen_conn, handler, params, principal_id, cursor_xid, cursor_id, jsonable)
                if (cursor_xid, cursor_id) != prev:
                    last_send = time.monotonic()
                if pending_target_xid is not None and xmin_before_drain > pending_target_xid:
                    pending_target_xid = None
            if (time.monotonic() - last_send) >= keepalive_seconds:
                handler.wfile.write(b': keepalive\n\n')
                handler.wfile.flush()
                last_send = time.monotonic()
    except Exception:  # noqa: BLE001
        if not headers_sent:
            with suppress(OSError):
                handler._send(503, {'ok': False, 'error': 'stream_unavailable'})
        handler.close_connection = True
    finally:
        if listen_conn is not None:
            with suppress(OSError, psycopg.Error):
                listen_conn.close()

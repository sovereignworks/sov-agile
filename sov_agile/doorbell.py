"""Observation-only Agent Inbox doorbell poller (100% Python 3.12 stdlib, zero LLM calls).

Polls sov-agile's `list_handoff_changes` using a durable (updated_at, id) cursor,
tracks separate `observed`, `queued`, and `confirmed` states, ignores self-actions
and broadcasts, and optionally invokes a fixed local notification command with
structured metadata env vars (never interpolating untrusted message text).
"""
from __future__ import annotations

import argparse
import fcntl
import json
import os
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterator


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _validate_url(raw_url: str) -> str:
    parsed = urllib.parse.urlsplit(raw_url.strip())
    host = (parsed.hostname or '').lower()
    if parsed.scheme == 'http' and host in ('127.0.0.1', 'localhost', '::1'):
        return raw_url.strip().rstrip('/')
    if parsed.scheme == 'https' and host.endswith('.ts.net'):
        return raw_url.strip().rstrip('/')
    raise PermissionError('agile_url_must_be_loopback_or_ts_net')


def _default_state() -> dict[str, Any]:
    return {'schema_version': 1, 'cursor': None, 'observed': {}, 'queued': {}, 'confirmed': {}}


def load_state(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return _default_state()
    raw = json.loads(path.read_text(encoding='utf-8'))
    base = _default_state()
    if isinstance(raw, dict):
        for key in ('cursor', 'observed', 'queued', 'confirmed'):
            if key in raw and raw[key] is not None:
                base[key] = raw[key]
    return base


def save_state(path: Path, state: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + '.tmp')
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.write(fd, (json.dumps(state, indent=2, sort_keys=True) + '\n').encode('utf-8'))
    finally:
        os.close(fd)
    os.replace(tmp, path)


def _rpc_changes(base_url: str, token: str, cursor: dict[str, Any] | None, limit: int = 50) -> dict[str, Any]:
    args: dict[str, Any] = {
        'include_broadcasts': False,
        'exclude_self_actions': True,
        'limit': limit,
    }
    if isinstance(cursor, dict):
        if cursor.get('after_xid'):
            args['after_xid'] = str(cursor['after_xid'])
        if cursor.get('since_updated_at'):
            args['since_updated_at'] = str(cursor['since_updated_at'])
        if cursor.get('after_id'):
            args['after_id'] = str(cursor['after_id'])
    payload = json.dumps({'schema_version': 1, 'op': 'list_handoff_changes', 'args': args}).encode('utf-8')
    req = urllib.request.Request(
        f'{base_url}/v1/rpc',
        data=payload,
        headers={'Content-Type': 'application/json', 'Authorization': f'Bearer {token}'},
        method='POST',
    )
    with urllib.request.urlopen(req, timeout=20) as resp:  # noqa: S310 - validated loopback/ts.net URL
        body = json.loads(resp.read().decode('utf-8'))
    if not body.get('ok'):
        raise RuntimeError(f"rpc_error:{body.get('error', 'unknown')}")
    return body['result']


def _event_key(item: dict[str, Any]) -> str:
    return f"{item['id']}@{item['updated_at']}"


def _safe_metadata(item: dict[str, Any]) -> dict[str, Any]:
    return {
        'id': str(item.get('id') or ''),
        'sender_id': str(item.get('sender_id') or ''),
        'recipient': str(item.get('recipient') or ''),
        'replied_by': str(item.get('replied_by') or ''),
        'status': str(item.get('status') or ''),
        'ref_id': str(item.get('ref_id') or ''),
        'updated_at': str(item.get('updated_at') or ''),
        'observed_at': _utc_now(),
    }


_MAX_ENV_ITEMS = 50


def _run_notify_cmd(cmd: list[str], meta: dict[str, Any]) -> int:
    env = os.environ.copy()
    ids = list(meta.get('ids') or [meta['id']])
    keys = list(meta.get('keys') or [])
    senders = list(meta.get('senders') or ([meta['sender_id']] if meta.get('sender_id') else []))
    truncated = len(ids) > _MAX_ENV_ITEMS or len(keys) > _MAX_ENV_ITEMS or len(senders) > _MAX_ENV_ITEMS
    env.update({
        'SOV_HANDOFF_COUNT': str(meta.get('count', 1)),
        'SOV_HANDOFF_TRUNCATED': '1' if truncated else '0',
        'SOV_HANDOFF_IDS': ','.join(ids[:_MAX_ENV_ITEMS]),
        'SOV_HANDOFF_KEYS': ','.join(keys[:_MAX_ENV_ITEMS]),
        'SOV_HANDOFF_SENDERS': ','.join(senders[:_MAX_ENV_ITEMS]),
        'SOV_HANDOFF_ID': meta['id'],
        'SOV_HANDOFF_SENDER': meta['sender_id'],
        'SOV_HANDOFF_RECIPIENT': meta['recipient'],
        'SOV_HANDOFF_REPLIED_BY': meta['replied_by'],
        'SOV_HANDOFF_STATUS': meta['status'],
        'SOV_HANDOFF_REF_ID': meta['ref_id'],
        'SOV_HANDOFF_UPDATED_AT': meta['updated_at'],
    })
    payload = json.dumps(meta, separators=(',', ':'))
    proc = subprocess.run(cmd, input=payload, env=env, shell=False, capture_output=True, text=True, timeout=30, check=False)
    return int(proc.returncode)


@contextmanager
def _state_lock(path: Path, suffix: str = '.lock') -> Iterator[None]:
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = path.with_suffix(path.suffix + suffix)
    with lock_path.open('a+', encoding='utf-8') as fh:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


def _build_batch_meta(pending: list[tuple[str, dict[str, Any]]]) -> dict[str, Any]:
    latest = pending[-1][1]
    ids = list(dict.fromkeys(m['id'] for _, m in pending))
    keys = [k for k, _ in pending]
    senders = list(dict.fromkeys(m.get('replied_by') or m.get('sender_id') or '' for _, m in pending))
    return {
        **latest,
        'count': len(pending),
        'ids': ids,
        'keys': keys,
        'senders': [s for s in senders if s],
    }


def poll_once(
    base_url: str,
    token: str,
    state_path: Path,
    *,
    notify_cmd: list[str] | None = None,
    notifier: Callable[[dict[str, Any]], int] | None = None,
    limit: int = 50,
) -> dict[str, Any]:
    """Drain new/updated handoff changes safely with exclusive poller dedup and 1 batched notification."""
    url = _validate_url(base_url)
    newly_observed: list[str] = []
    newly_queued: list[str] = []
    notify_fn = notifier or ((lambda meta: _run_notify_cmd(notify_cmd, meta)) if notify_cmd else None)

    with _state_lock(state_path, suffix='.poll.lock'):
        with _state_lock(state_path):
            cursor = load_state(state_path).get('cursor')

        while True:
            page = _rpc_changes(url, token, cursor, limit=limit)
            items = page.get('items') or []
            with _state_lock(state_path):
                state = load_state(state_path)
                for item in items:
                    key = _event_key(item)
                    if key not in state['observed']:
                        state['observed'][key] = _safe_metadata(item)
                        newly_observed.append(key)
                if page.get('next_cursor') is not None:
                    state['cursor'] = page['next_cursor']
                cursor = state['cursor']
                save_state(state_path, state)
            if not page.get('has_more'):
                break

        if notify_fn is not None:
            with _state_lock(state_path):
                snap = load_state(state_path)
                pending = [
                    (key, meta)
                    for key, meta in snap['observed'].items()
                    if key not in snap['queued'] and key not in snap['confirmed']
                ]
            if pending:
                batch_meta = _build_batch_meta(pending)
                rc = notify_fn(batch_meta)
                if rc == 0:
                    queued_at = _utc_now()
                    with _state_lock(state_path):
                        fresh = load_state(state_path)
                        for key, _ in pending:
                            fresh['queued'][key] = {'queued_at': queued_at, 'notify_rc': rc}
                        save_state(state_path, fresh)
                    newly_queued.extend(key for key, _ in pending)

    return {'observed': newly_observed, 'queued': newly_queued, 'cursor': cursor}


def confirm_event(state_path: Path, event_key: str) -> dict[str, Any]:
    """Mark an observed/queued handoff event as confirmed by the receiving session."""
    with _state_lock(state_path):
        state = load_state(state_path)
        if event_key not in state['observed']:
            raise KeyError(f'unknown_event_key:{event_key}')
        state['confirmed'][event_key] = {'confirmed_at': _utc_now()}
        save_state(state_path, state)
    return {'confirmed': event_key}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='Observation-only sov-agile Agent Inbox doorbell poller')
    parser.add_argument('--url', required=True, help='sov-agile base URL (loopback http or *.ts.net https)')
    parser.add_argument('--token-file', required=True, type=Path, help='Principal token file')
    parser.add_argument('--state-file', required=True, type=Path, help='Durable JSON state path')
    parser.add_argument('--interval', type=float, default=60.0)
    parser.add_argument('--max-backoff', type=float, default=300.0)
    parser.add_argument('--once', action='store_true')
    parser.add_argument('--confirm', default='', help='Confirm one observed <id>@<updated_at> event key and exit')
    parser.add_argument('--notify-cmd', nargs=argparse.REMAINDER, default=[])
    args = parser.parse_args(argv)
    if args.confirm:
        print(json.dumps(confirm_event(args.state_file, args.confirm.strip())))
        return 0
    token = args.token_file.read_text(encoding='utf-8').strip()
    if not token:
        raise SystemExit('token_file_empty')
    notify_cmd = [c for c in (args.notify_cmd or []) if c != '--']
    failures = 0
    while True:
        try:
            res = poll_once(args.url, token, args.state_file, notify_cmd=notify_cmd or None)
            failures = 0
            if res['observed'] or res['queued']:
                print(json.dumps(res), flush=True)
        except (urllib.error.URLError, RuntimeError, OSError) as exc:
            failures += 1
            print(json.dumps({'warning': 'poll_failed', 'failures': failures, 'detail': str(exc)}), flush=True)
        if args.once:
            return 0 if failures == 0 else 1
        delay = min(float(args.max_backoff), max(1.0, float(args.interval)) * (2 ** min(failures, 6)))
        time.sleep(delay)


if __name__ == '__main__':
    raise SystemExit(main())

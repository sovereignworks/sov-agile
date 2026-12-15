"""Chaos/concurrency tests for sov-agile against real PostgreSQL 17."""
import inspect
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
import uuid

import psycopg
from psycopg.rows import dict_row

from sov_agile import server
from sov_agile.store import AgileStore, STORY_TRANSITIONS

DSN = os.environ.get('SOV_AGILE_TEST_DSN')
RUNTIME_DSN = os.environ.get('SOV_AGILE_RUNTIME_DSN')
TABLES = (
    'principals', 'programs', 'visions', 'vision_versions', 'mvps', 'stories',
    'story_events', 'sprints', 'sprint_stories', 'evidence', 'deliveries',
    'decisions', 'approvals', 'review_requests', 'deployment_observations',
    'po_memory',
)
_ALIASES = {
    'code': 'program_code', 'program': 'program_code', 'vision': 'vision_id',
    'mvp': 'mvp_id', 'story': 'story_id', 'target': 'target_id',
    'author': 'authored_by', 'actor': 'actor_id', 'user': 'actor_id',
    'principal': 'principal_id', 'reviewer': 'reviewer_id',
    'to': 'to_status', 'new_status': 'to_status', 'status': 'to_status',
    'ordered_ids': 'story_ids', 'ordered_story_ids': 'story_ids',
    'ids': 'story_ids', 'rank_value': 'rank', 'position': 'rank',
}


def _guard_test_db_name(db_name):
    if not isinstance(db_name, str) or not db_name.endswith('_test'):
        raise RuntimeError('refusing_to_truncate_non_test_db')
    return db_name


def _assert_test_db(dsn):
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT current_database()')
            row = cur.fetchone()
    name = row[0] if row else None
    if isinstance(name, dict):
        name = name.get('current_database')
    return _guard_test_db_name(name)


def _truncate_tables(dsn):
    _assert_test_db(dsn)
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute('TRUNCATE ' + ', '.join(TABLES) + ' RESTART IDENTITY CASCADE')


class TestTruncateGuardUnit(unittest.TestCase):
    def test_guard_raises_on_non_test_db(self):
        for bad in ('production', 'sov_agile', 'agile_prod', '', None):
            with self.assertRaisesRegex(RuntimeError, 'refusing_to_truncate_non_test_db'):
                _guard_test_db_name(bad)
        self.assertEqual(_guard_test_db_name('sov_agile_test'), 'sov_agile_test')


def _uid(prefix):
    return f'{prefix}-{uuid.uuid4().hex[:10]}'


def _rid(row):
    return row['id'] if isinstance(row, dict) else getattr(row, 'id')


def _invoke(method, pool):
    sig = inspect.signature(method)
    kwargs = {}
    for name, param in sig.parameters.items():
        if name == 'self' or param.kind in (param.VAR_POSITIONAL,):
            continue
        if param.kind == param.VAR_KEYWORD:
            kwargs.update(pool)
            continue
        key = name if name in pool else _ALIASES.get(name)
        if key and key in pool:
            kwargs[name] = pool[key]
        elif name in pool:
            kwargs[name] = pool[name]
        elif param.default is inspect.Parameter.empty:
            kwargs[name] = pool.get('title', _uid('x'))
    return method(**kwargs)


def _first(store, names, pool):
    for name in names:
        method = getattr(store, name, None)
        if callable(method):
            return _invoke(method, pool)
    raise AssertionError(f'none of {names} found on AgileStore')


def _cols(conn, table):
    rows = conn.execute("SELECT column_name FROM information_schema.columns WHERE table_schema='public' AND table_name=%s", (table,)).fetchall()
    return {r['column_name'] for r in rows}


@unittest.skipUnless(DSN, 'SOV_AGILE_TEST_DSN is not set')
class TestAgilePg17Chaos(unittest.TestCase):
    def setUp(self):
        _truncate_tables(DSN)

    def _chain(self, store, tag, *, seed_principal=True):
        code = _uid(tag)
        pool = {'program_code': code, 'code': code, 'title': f'Prog {tag}', 'body': 'vision body', 'authored_by': 'tester', 'actor_id': 'tester', 'rationale': 'chaos', 'name': f'Prog {tag}'}
        prog = _invoke(store.upsert_program, pool)
        pool['program_code'] = prog.get('code', code) if isinstance(prog, dict) else code
        if seed_principal:
            store.upsert_principal('tester', 'human', 'Tester')
        vision = _invoke(store.create_vision, pool)
        pool['vision_id'] = _rid(vision)
        mvp = store.create_mvp(pool['program_code'], pool['vision_id'], pool['title'])
        pool['mvp_id'] = _rid(mvp)
        return pool

    def _story(self, store, pool, title):
        local = dict(pool, title=title, body='story body', description='story body')
        story = _invoke(store.create_story, local)
        return story

    def _principal(self, store, pid, family, kind='agent'):
        pool = {'id': pid, 'kind': kind, 'display_name': pid, 'model_family': family, 'active': True, 'is_active': True, 'status': 'active'}
        return _first(store, ['upsert_principal', 'create_principal'], pool)

    def test_parallel_claim_review_race(self):
        store = AgileStore(DSN)
        pool = self._chain(store, 'race')
        story = self._story(store, pool, 'Race story')
        author = _uid('author')
        self._principal(store, author, 'openai')
        reviewers = [_uid(f'rev{i}') for i in range(5)]
        for rid in reviewers:
            self._principal(store, rid, 'meta')
        rpool = dict(pool, story_id=_rid(story), target_id=_rid(story), target_type='story', target_sha='a' * 40, author_id=author, requested_by=author, title='Review race', body='please review')
        review = _first(store, ['create_review_request', 'request_review', 'create_review', 'open_review_request'], rpool)
        review_id = _rid(review)
        barrier = threading.Barrier(5)
        outcomes = []
        lock = threading.Lock()
        def worker(reviewer_id):
            try:
                barrier.wait(timeout=10)
                AgileStore(DSN).claim_review(review_id, reviewer_id)
                with lock:
                    outcomes.append(('ok', reviewer_id, None))
            except (ValueError, PermissionError, psycopg.Error) as exc:
                self.assertIsInstance(exc, (ValueError, PermissionError, psycopg.Error))
                with lock:
                    outcomes.append(('fail', reviewer_id, exc))
        threads = [threading.Thread(target=worker, args=(r,)) for r in reviewers]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
        self.assertFalse(any(t.is_alive() for t in threads), 'claim thread hung')
        self.assertEqual(len(outcomes), 5)
        self.assertEqual(sum(1 for o in outcomes if o[0] == 'ok'), 1, outcomes)
        self.assertEqual(sum(1 for o in outcomes if o[0] == 'fail'), 4, outcomes)
        for _, _, exc in outcomes:
            if exc is not None:
                self.assertNotIsInstance(exc, (KeyboardInterrupt, SystemExit))

    def test_concurrent_story_transitions_and_ranking(self):
        store = AgileStore(DSN)
        pool = self._chain(store, 'rank')
        stories = [self._story(store, pool, f'Story {i}') for i in range(4)]
        ids = [_rid(s) for s in stories]
        rank_names = ['rank_stories', 'set_story_ranks', 'reorder_stories', 'order_stories', 'rank_story', 'set_story_rank']
        errors = []
        barrier = threading.Barrier(4)
        def rank_all(s):
            probe = next((n for n in rank_names if callable(getattr(s, n, None))), None)
            self.assertIsNotNone(probe, 'no ranking method on AgileStore')
            if probe.endswith('stories') or 'reorder' in probe or 'order_' in probe:
                _first(s, [probe], dict(pool, story_ids=ids, ordered_ids=ids))
            else:
                for i, sid in enumerate(ids):
                    _first(s, [probe], dict(pool, story_id=sid, rank=(i + 1) * 10, position=(i + 1) * 10))
        def worker(index, sid):
            try:
                barrier.wait(timeout=10)
                s = AgileStore(DSN)
                _first(s, ['transition_story', 'change_story_status', 'move_story', 'update_story_status', 'set_story_status'], dict(pool, story_id=sid, id=sid, to_status='ready', actor_id='tester'))
                rank_all(s)
            except (ValueError, PermissionError, psycopg.Error, AssertionError) as exc:
                self.assertIsNotNone(exc)
                errors.append(exc)
        threads = [threading.Thread(target=worker, args=(i, sid)) for i, sid in enumerate(ids)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
        self.assertFalse(any(t.is_alive() for t in threads), 'deadlock: thread hung')
        self.assertEqual(errors, [])
        rank_all(AgileStore(DSN))
        with psycopg.connect(DSN, row_factory=dict_row) as conn:
            scols = _cols(conn, 'stories')
            rank_col = next((c for c in ('rank', 'backlog_rank', 'position', 'sort_order', 'rank_value') if c in scols), None)
            self.assertIsNotNone(rank_col, f'no rank column in {scols}')
            rows = conn.execute(f'SELECT id, "{rank_col}" AS r FROM stories WHERE id = ANY(%s)', (ids,)).fetchall()
            by_id = {r['id']: r['r'] for r in rows}
            self.assertEqual([by_id[sid] for sid in ids], [10, 20, 30, 40])
            hcols = _cols(conn, 'story_events')
            order = next((c for c in ('seq', 'sequence', 'version', 'id', 'created_at', 'recorded_at') if c in hcols), None)
            self.assertIsNotNone(order, f'no ordering column in {hcols}')
            for sid in ids:
                hist = conn.execute(f'SELECT * FROM story_events WHERE story_id=%s ORDER BY "{order}"', (sid,)).fetchall()
                self.assertGreaterEqual(len(hist), 1, f'no history for {sid}')
                seq = [h[order] for h in hist]
                self.assertEqual(seq, sorted(seq), 'history not monotonic')
                to_c = next((c for c in ('to_status', 'new_status', 'status') if c in hcols), None)
                from_c = next((c for c in ('from_status', 'old_status') if c in hcols), None)
                if to_c:
                    current = 'backlog'
                    for h in hist:
                        if from_c and h[from_c]:
                            self.assertEqual(h[from_c], current)
                        nxt = h[to_c]
                        if nxt != current:
                            self.assertIn(nxt, STORY_TRANSITIONS.get(current, set()), f'invalid {current}->{nxt}')
                            current = nxt
                    self.assertEqual(current, 'ready')

    def test_least_privilege_runtime_role_cannot_run_ddl_but_runs_all_ops(self):
        if not RUNTIME_DSN:
            self.skipTest('SOV_AGILE_RUNTIME_DSN is not set')
        # Seed test principal strictly as table owner (runtime role must not require principals INSERT)
        AgileStore(DSN).upsert_principal('tester', 'human', 'Tester')
        with psycopg.connect(RUNTIME_DSN) as conn:
            with self.assertRaises(psycopg.errors.InsufficientPrivilege):
                conn.execute('CREATE TABLE evil_ddl (x INT)')
            conn.rollback()
        store = AgileStore(RUNTIME_DSN)
        pool = self._chain(store, 'leastpriv', seed_principal=False)
        story = self._story(store, pool, 'Least-priv story')
        self.assertTrue(_rid(story))
        backlog = store.query_backlog(program_code=pool['program_code'], include_orphans=True)
        self.assertTrue(any(_rid(s) == _rid(story) for s in backlog))
        program_code = pool['program_code']
        store.po_remember(program_code, 'tester', 'turn_summary', 'runtime role works')
        recalled = store.po_recall(program_code, 'tester')
        self.assertIsNotNone(recalled)
        # 00560806: doctor DSN via temp 0400 --dsn-file instead of --dsn flag.
        with tempfile.TemporaryDirectory() as tmp:
            dsn_path = os.path.join(tmp, 'dsn')
            with open(dsn_path, 'w', encoding='utf-8') as handle:
                handle.write(RUNTIME_DSN)
            os.chmod(dsn_path, 0o400)
            proc = subprocess.run([sys.executable, '-m', 'sov_agile', 'doctor', '--dsn-file', dsn_path], capture_output=True, text=True, timeout=60)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            report = json.loads(proc.stdout.strip().splitlines()[-1])
            self.assertTrue(report['ok'], report)
            self.assertFalse(report['is_superuser'], report)

    def test_mcp_stdio_bridge_e2e(self):
        store = AgileStore(DSN)
        pool = self._chain(store, 'mcp')
        story = self._story(store, pool, 'MCP story')
        story_id = _rid(story)
        program_code = pool['program_code']
        agent_id = _uid('agent')
        po_id = _uid('po')
        self._principal(store, agent_id, 'openai', kind='agent')
        self._principal(store, po_id, 'meta', kind='po')
        real_sha = store.artifact_content_sha256('story', story_id)
        self.assertEqual(len(real_sha), 64)
        factory_secret = _uid('factory-secret')
        po_secret = _uid('po-secret')
        tokens_map = {factory_secret: {'principal': agent_id, 'scope': 'factory'}, po_secret: {'principal': po_id, 'scope': 'po'}}
        httpd = server.create_server(AgileStore(DSN), tokens_map, host='127.0.0.1', port=0)
        self.addCleanup(httpd.server_close)
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 5)
        self.addCleanup(httpd.shutdown)
        base_url = f'http://127.0.0.1:{httpd.server_address[1]}'
        base_env = {k: os.environ[k] for k in ('PATH', 'HOME', 'PYTHONPATH', 'SYSTEMROOT') if k in os.environ}
        denied = subprocess.run([sys.executable, '-m', 'sov_agile', 'mcp', '--url', base_url], input='', capture_output=True, text=True, timeout=15, env=base_env)
        self.assertEqual(denied.returncode, 2, denied.stderr)
        # 00560806: MCP token via temp 0400 SOV_AGILE_MCP_TOKEN_FILE instead of SOV_AGILE_MCP_TOKEN env.
        with tempfile.TemporaryDirectory() as tmp:
            token_path = os.path.join(tmp, 'token')
            with open(token_path, 'w', encoding='utf-8') as handle:
                handle.write(factory_secret)
            os.chmod(token_path, 0o400)
            child_env = dict(base_env, SOV_AGILE_MCP_TOKEN_FILE=token_path)
            denied2 = subprocess.run([sys.executable, '-m', 'sov_agile', 'mcp', '--url', base_url, '--dsn', 'forbidden'], input='', capture_output=True, text=True, timeout=15, env=child_env)
            self.assertEqual(denied2.returncode, 2, denied2.stderr)
            self.assertIn('unrecognized arguments: --dsn', denied2.stderr)
        def session(secret, calls):
            # 00560806: MCP token via temp 0400 SOV_AGILE_MCP_TOKEN_FILE instead of SOV_AGILE_MCP_TOKEN env.
            with tempfile.TemporaryDirectory() as tmp:
                token_path = os.path.join(tmp, 'token')
                with open(token_path, 'w', encoding='utf-8') as handle:
                    handle.write(secret)
                os.chmod(token_path, 0o400)
                env = dict(base_env, SOV_AGILE_MCP_TOKEN_FILE=token_path)
                requests = [{'jsonrpc': '2.0', 'id': index, 'method': method, 'params': params or {}} for index, (method, params) in enumerate(calls, 1)]
                payload = '\n'.join(json.dumps(req) for req in requests) + '\n'
                with subprocess.Popen([sys.executable, '-m', 'sov_agile', 'mcp', '--url', base_url], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env) as proc:
                    try:
                        out, err = proc.communicate(input=payload, timeout=15)
                    finally:
                        if proc.poll() is None:
                            proc.kill()
                            proc.communicate(timeout=5)
                self.assertEqual(proc.returncode, 0, err)
                responses = [json.loads(line) for line in out.splitlines() if line.strip()]
                self.assertEqual(len(responses), len(requests))
                self.assertEqual([response['id'] for response in responses], [request['id'] for request in requests])
                return responses
        forged_args = {'program_code': program_code, 'artifact_kind': 'story', 'artifact_id': story_id, 'target_sha256': real_sha, 'outcome': 'approved', 'verbatim_quote': 'forged', 'signer_id': agent_id}
        factory_responses = session(factory_secret, [('initialize', {'protocolVersion': '2024-11-05', 'capabilities': {}, 'clientInfo': {'name': 'test', 'version': '0'}}), ('tools/list', {}), ('tools/call', {'name': 'list_programs', 'arguments': {}}), ('tools/call', {'name': 'sign_approval', 'arguments': forged_args})])
        init = factory_responses[0]
        result = init.get('result', {})
        self.assertTrue(result.get('protocolVersion'), init)
        self.assertEqual(result.get('serverInfo', {}).get('name'), 'sov-agile')
        listed = factory_responses[1]
        tools = listed.get('result', {}).get('tools', [])
        names = {t.get('name') for t in tools}
        self.assertGreaterEqual(len(tools), 18, names)
        self.assertNotIn('upsert_principal', names)
        for required in ('create_story', 'sign_approval', 'po_remember', 'po_recall'):
            self.assertIn(required, names)
        called = factory_responses[2]
        cres = called.get('result', {})
        self.assertFalse(cres.get('isError'), called)
        self.assertIn('content', cres, called)
        forged = factory_responses[3]
        fres = forged.get('result', {})
        self.assertTrue(fres.get('isError') or 'error' in forged, f'agent forged approval: {forged}')
        self.assertTrue(fres.get('isError'), forged)
        content = fres.get('content') or []
        err_text = ''
        if content and isinstance(content[0], dict):
            err_text = str(content[0].get('text', ''))
        if not err_text:
            err_text = json.dumps(forged)
        lowered = err_text.lower()
        self.assertNotIn('unexpected_argument', lowered)
        self.assertTrue(any(w in lowered for w in ('forbidden', 'permission', 'scope', 'human', 'insufficient', 'unauthorized')), err_text)
        po_program = _uid('mcpprog')
        po_responses = session(po_secret, [('initialize', {'protocolVersion': '2024-11-05', 'capabilities': {}, 'clientInfo': {'name': 'test', 'version': '0'}}), ('tools/list', {}), ('tools/call', {'name': 'upsert_program', 'arguments': {'code': po_program, 'title': 'MCP Program'}})])
        self.assertTrue(po_responses[0].get('result', {}).get('protocolVersion'), po_responses[0])
        self.assertGreaterEqual(len(po_responses[1].get('result', {}).get('tools', [])), 18)
        po_called = po_responses[2].get('result', {})
        self.assertFalse(po_called.get('isError'), po_responses[2])


if __name__ == '__main__':
    unittest.main()

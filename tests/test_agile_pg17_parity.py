import hashlib
import http.client
import json
import os
import tempfile
import threading
import unittest
import urllib.parse
from pathlib import Path

import psycopg

from sov_agile.migrator import migrate
from sov_agile.server import create_server
from sov_agile.store import AgileStore

MIGRATIONS = Path(__file__).resolve().parents[1] / 'migrations'
TABLES = (
    'principals', 'programs', 'visions', 'vision_versions', 'mvps', 'stories',
    'story_events', 'sprints', 'sprint_stories', 'evidence', 'deliveries',
    'decisions', 'approvals', 'review_requests', 'deployment_observations',
    'po_memory',
)
SHA = hashlib.sha256(b'approved-artifact').hexdigest()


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


class TestTruncateGuardUnit(unittest.TestCase):
    def test_guard_raises_on_non_test_db(self):
        for bad in ('production', 'sov_agile', 'agile_prod', '', None):
            with self.assertRaisesRegex(RuntimeError, 'refusing_to_truncate_non_test_db'):
                _guard_test_db_name(bad)
        self.assertEqual(_guard_test_db_name('sov_agile_test'), 'sov_agile_test')


class TestAgilePg17Parity(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dsn = os.environ['SOV_AGILE_TEST_DSN']
        _guard_test_db_name(cls.dsn.rsplit('/', 1)[-1].split('?')[0] if '/' in cls.dsn else cls.dsn)
        conn = psycopg.connect(cls.dsn)
        try:
            migrate(conn, MIGRATIONS)
        finally:
            conn.close()

    def setUp(self):
        _assert_test_db(self.dsn)
        with psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute('TRUNCATE ' + ', '.join(TABLES) + ' RESTART IDENTITY CASCADE')
        self.store = AgileStore(self.dsn)

    def _query(self, sql_text, params=()):
        with psycopg.connect(self.dsn) as conn:
            with conn.cursor() as cur:
                cur.execute(sql_text, params)
                return cur.fetchall()

    def _hierarchy(self):
        s = self.store
        s.upsert_principal('mark', 'human', 'Mark Human')
        s.upsert_principal('sage', 'po', 'Sage PO')
        s.upsert_principal('codex-1', 'agent', 'Codex', model_family='openai')
        s.upsert_principal('rev-openai', 'agent', 'Same', model_family='openai')
        s.upsert_principal('rev-meta', 'agent', 'Meta', model_family='meta')
        s.upsert_program('P1', 'Program One', owner_principal_id='sage')
        vision = s.create_vision('P1', 'Vision v1', 'Build the thing', authored_by='sage')
        mvp = s.create_mvp('P1', vision['id'], 'MVP One')
        story = s.create_story('P1', vision['id'], 'Alpha Zephyr story', 'Deliver quantum banana capability', mvp_id=mvp['id'], accountable_po_id='sage', actor_id='sage')
        return vision, mvp, story

    def test_migrations_idempotent_and_tamper_guard(self):
        conn = psycopg.connect(self.dsn)
        try:
            first = migrate(conn, MIGRATIONS)
            second = migrate(conn, MIGRATIONS)
            self.assertEqual(first['current_version'], second['current_version'])
            self.assertEqual(second['applied'], [])
            with tempfile.TemporaryDirectory() as tmp:
                target = Path(tmp) / '0001_init.sql'
                target.write_text((MIGRATIONS / '0001_init.sql').read_text() + '-- tamper\n', encoding='utf-8')  # test_gate: allow-source-read
                with self.assertRaises((ValueError, RuntimeError)):
                    migrate(conn, tmp)
        finally:
            conn.close()

    def test_hierarchy_versioning_and_sprint_invariance(self):
        s = self.store
        vision, mvp, story = self._hierarchy()
        revised = s.revise_vision(vision['id'], 'Vision v2', 'Build more', authored_by='sage', rationale='learned')
        self.assertEqual(revised['current_version'], 2)
        rows = self._query('SELECT version FROM vision_versions WHERE vision_id=%s ORDER BY version', (vision['id'],))
        self.assertEqual([r[0] for r in rows], [1, 2])
        with self.assertRaises(ValueError):
            s.transition_story(story['id'], 'done', actor_id='sage')
        in_progress = s.transition_story(story['id'], 'in_progress', actor_id='sage')
        self.assertEqual(in_progress['status'], 'in_progress')
        moved = s.transition_story(story['id'], 'in_review', actor_id='sage')
        self.assertEqual(moved['current_version'], story['current_version'] + 2)
        self.assertEqual(moved['status'], 'in_review')
        history = s.story_history(story['id'])
        self.assertEqual([e['event_type'] for e in history['story_events']], ['created', 'status_changed', 'status_changed'])
        self.assertEqual(history['story_events'][2]['version'], moved['current_version'])
        sprint = s.plan_sprint('P1', 'Ship alpha', [story['id']])
        closed = s.close_sprint(sprint['id'])
        self.assertEqual(closed['status'], 'closed')
        after = s.story_history(story['id'])['story']
        self.assertEqual(after['vision_id'], vision['id'])
        self.assertEqual(after['mvp_id'], mvp['id'])

    def test_backlog_search_ranking_and_orphans(self):
        s = self.store
        vision, mvp, first = self._hierarchy()
        second = s.create_story('P1', vision['id'], 'Beta story', 'plain body', mvp_id=mvp['id'])
        third = s.create_story('P1', vision['id'], 'Gamma story', 'plain body', mvp_id=mvp['id'])
        orphan = s.create_story('P1', vision['id'], 'Orphan story', 'no mvp')
        ranked = s.rank_stories('P1', [third['id'], first['id'], second['id']])
        self.assertEqual([r['id'] for r in ranked], [third['id'], first['id'], second['id']])
        backlog = s.query_backlog(program_code='P1')
        ordered = [r['id'] for r in backlog if r['id'] in {first['id'], second['id'], third['id']}]
        self.assertEqual(ordered, [third['id'], first['id'], second['id']])
        found = s.query_backlog(program_code='P1', search_text='Zephyr')
        self.assertEqual([r['id'] for r in found], [first['id']])
        found = s.query_backlog(program_code='P1', search_text='quantum')
        self.assertEqual([r['id'] for r in found], [first['id']])
        with_orphans = s.query_backlog(program_code='P1', include_orphans=True)
        flags = {r['id']: r['is_orphan'] for r in with_orphans}
        self.assertTrue(flags[orphan['id']])

    def test_evidence_gated_deliveries(self):
        s = self.store
        _, _, story = self._hierarchy()
        with self.assertRaises(ValueError):
            s.record_delivery(story['id'], 'repo', 'abc123', 'local', status='verified')
        failed = s.record_evidence(story['id'], 'test', False, 'tests failed', recorded_by='codex-1')
        with self.assertRaises(ValueError):
            s.record_delivery(story['id'], 'repo', 'abc123', 'local', status='verified', evidence_ids=[failed['id']])
        passed = s.record_evidence(story['id'], 'test', True, 'tests passed', recorded_by='codex-1')
        delivery = s.record_delivery(story['id'], 'repo', 'abc123', 'local', status='verified', evidence_ids=[passed['id']], delivered_by='codex-1')
        self.assertEqual(delivery['status'], 'verified')
        self.assertEqual(delivery['evidence_ids'], [passed['id']])

    def test_server_side_human_approval_authority(self):
        s = self.store
        _, _, story = self._hierarchy()
        real_sha = s.artifact_content_sha256('story', story['id'])
        self.assertEqual(len(real_sha), 64)
        for signer in ('codex-1', 'sage'):
            with self.assertRaises(PermissionError):
                s.sign_approval('P1', 'story', story['id'], real_sha, 'approved', 'I approve this exactly', signer)
        approval = s.sign_approval('P1', 'story', story['id'], real_sha, 'approved', 'I approve this exactly', 'mark')
        self.assertEqual(approval['signer_id'], 'mark')
        self.assertEqual(approval['verbatim_quote'], 'I approve this exactly')
        self.assertEqual(approval['target_sha256'], real_sha)

    def test_sign_approval_forged_sha_mismatch_and_none_target(self):
        s = self.store
        _, _, story = self._hierarchy()
        real_sha = s.artifact_content_sha256('story', story['id'])
        forged_sha = ('0' * 64) if real_sha != ('0' * 64) else ('1' * 64)
        with self.assertRaisesRegex(ValueError, 'content_sha_mismatch'):
            s.sign_approval('P1', 'story', story['id'], forged_sha, 'approved', 'I approve this exactly', 'mark')
        with self.assertRaisesRegex(ValueError, 'content_sha_mismatch'):
            s.sign_approval('P1', 'story', story['id'], SHA, 'approved', 'I approve this exactly', 'mark')
        approval = s.sign_approval('P1', 'story', story['id'], None, 'approved', 'I approve this exactly', 'mark')
        self.assertEqual(approval['target_sha256'], real_sha)
        self.assertEqual(approval['signer_id'], 'mark')

    def test_verified_to_done_requires_human_acceptance(self):
        s = self.store
        _, _, story = self._hierarchy()
        s.transition_story(story['id'], 'in_progress', actor_id='sage')
        s.transition_story(story['id'], 'in_review', actor_id='sage')
        s.upsert_principal('muse-1', 'agent', 'Muse', model_family='meta')
        commit_sha = 'a' * 40
        evidence = s.record_evidence(story['id'], 'test', True, 'tests passed',
                                     exit_code=0, recorded_by='codex-1')
        delivery = s.record_delivery(story['id'], 'repo', commit_sha, 'local',
                                     status='verified', evidence_ids=[evidence['id']],
                                     delivered_by='codex-1')
        self.assertEqual(delivery['status'], 'verified')
        review = s.request_review(story['id'], commit_sha, author_id='codex-1')
        s.claim_review(review['id'], 'muse-1')
        verdict = s.record_review_verdict(review['id'], 'muse-1', 'approved', 'looks good')
        self.assertEqual(verdict['status'], 'approved')
        verified = s.transition_story(story['id'], 'verified', actor_id='sage')
        self.assertEqual(verified['status'], 'verified')
        with self.assertRaisesRegex(PermissionError, 'human_acceptance_required'):
            s.transition_story(story['id'], 'done', actor_id='sage')
        real_sha = s.artifact_content_sha256('story', story['id'])
        s.sign_approval('P1', 'story', story['id'], real_sha, 'approved', 'I accept this story', 'mark')
        done = s.transition_story(story['id'], 'done', actor_id='sage')
        self.assertEqual(done['status'], 'done')

    def test_po_recall_privacy_tier_filtering(self):
        s = self.store
        self._hierarchy()
        external = s.po_remember('P1', 'sage', 'fact', 'External preference', provenance='human_authored', privacy_tier='external_ok')
        local = s.po_remember('P1', 'sage', 'fact', 'Local only preference', provenance='human_authored', privacy_tier='local_only')
        external_ids = {r['id'] for r in s.po_recall('P1', 'sage', max_privacy_tier='external_ok')}
        self.assertIn(external['id'], external_ids)
        self.assertNotIn(local['id'], external_ids)
        local_ids = {r['id'] for r in s.po_recall('P1', 'sage', max_privacy_tier='local_only')}
        self.assertIn(local['id'], local_ids)
        self.assertIn(external['id'], local_ids)
        default_ids = {r['id'] for r in s.po_recall('P1', 'sage')}
        self.assertNotIn(local['id'], default_ids)

    def test_sprint_verbs_update_story_and_delivery_idempotency(self):
        s = self.store
        _, _, story = self._hierarchy()
        sprint = s.plan_sprint('P1', 'Ship alpha', [story['id']])
        listed = s.list_sprints('P1')
        self.assertIn(sprint['id'], {r['id'] for r in listed})
        paused = s.pause_sprint(sprint['id'], reason='capacity')
        self.assertEqual(paused['status'], 'paused')
        resumed = s.resume_sprint(sprint['id'])
        self.assertNotEqual(resumed['status'], 'paused')
        self.assertIn(resumed['status'], ('active', 'in_progress', 'planned', 'resumed', 'open'))
        before = s.story_history(story['id'])['story_events']
        updated = s.update_story(story['id'], title='Alpha Zephyr updated', body='Deliver quantum banana capability v2', actor_id='sage')
        self.assertEqual(updated['title'], 'Alpha Zephyr updated')
        after = s.story_history(story['id'])['story_events']
        self.assertGreater(len(after), len(before))
        self.assertTrue(any('updat' in e['event_type'] for e in after), after)
        ev = s.record_evidence(story['id'], 'test', True, 'tests passed', recorded_by='codex-1')
        first = s.record_delivery(story['id'], 'repo', 'abc123', 'local', status='verified', evidence_ids=[ev['id']], delivered_by='codex-1')
        second = s.record_delivery(story['id'], 'repo', 'abc123', 'local', status='verified', evidence_ids=[ev['id']], delivered_by='codex-1')
        self.assertEqual(second['id'], first['id'])
        rows = self._query('SELECT COUNT(*) FROM deliveries WHERE story_id=%s AND repo=%s AND commit_sha=%s AND environment=%s', (story['id'], 'repo', 'abc123', 'local'))
        self.assertEqual(rows[0][0], 1)

    def _approved_review(self, story_id, target='sha-target-1'):
        s = self.store
        review = s.request_review(story_id, target, author_id='codex-1')
        with self.assertRaises(PermissionError):
            s.claim_review(review['id'], 'rev-openai')
        claimed = s.claim_review(review['id'], 'rev-meta')
        self.assertEqual(claimed['status'], 'claimed')
        verdict = s.record_review_verdict(review['id'], 'rev-meta', 'approved', 'looks good', findings=[])
        self.assertEqual(verdict['status'], 'approved')
        return review

    def test_cross_family_review_queue_and_sha_invalidation(self):
        _, _, story = self._hierarchy()
        stale = self._approved_review(story['id'], 'sha-target-1')
        with self.assertRaises(ValueError):
            self.store.record_review_merge(stale['id'], 'merge-sha', current_target_sha='sha-changed', actor_id='mark')
        fresh = self._approved_review(story['id'], 'sha-target-1')
        merged = self.store.record_review_merge(fresh['id'], 'merge-sha', current_target_sha='sha-target-1', actor_id='mark')
        self.assertEqual(merged['status'], 'merged')
        self.assertEqual(merged['merge_sha'], 'merge-sha')
        with self.assertRaises(ValueError):
            self.store.record_review_merge(fresh['id'], 'merge-sha-2', current_target_sha='sha-stale', actor_id='mark')
        hist = self.store.story_history(story['id'])
        fresh_after = next(r for r in hist['reviews'] if r['id'] == fresh['id'])
        self.assertEqual(fresh_after['status'], 'merged')

    def test_post_deploy_observation_to_feedback_story(self):
        s = self.store
        vision, mvp, story = self._hierarchy()
        ev = s.record_evidence(story['id'], 'test', True, 'ok', recorded_by='codex-1')
        delivery = s.record_delivery(story['id'], 'repo', 'abc123', 'local', status='verified', evidence_ids=[ev['id']])
        obs = s.record_observation(delivery['id'], 'feedback', 'users stuck', severity='warn', recorded_by='sage')
        follow = s.propose_feedback_story(obs['id'], 'Fix onboarding', 'Address observed friction', actor_id='sage')
        self.assertEqual(follow['parent_story_id'], story['id'])
        self.assertEqual(follow['vision_id'], vision['id'])
        self.assertEqual(follow['mvp_id'], mvp['id'])
        again = s.propose_feedback_story(obs['id'], 'Fix onboarding', 'Address observed friction')
        self.assertEqual(again['id'], follow['id'])

    def test_po_memory_remember_recall_and_supersede(self):
        s = self.store
        self._hierarchy()
        first = s.po_remember('P1', 'sage', 'fact', 'Prefers concise updates', provenance='human_authored')
        active = s.po_recall('P1', 'sage', max_privacy_tier="local_only")
        self.assertEqual([r['id'] for r in active], [first['id']])
        second = s.po_remember('P1', 'sage', 'fact', 'Prefers weekly updates', provenance='human_authored', supersedes_id=first['id'])
        active = s.po_recall('P1', 'sage', max_privacy_tier="local_only")
        self.assertEqual([r['id'] for r in active], [second['id']])
        everything = s.po_recall('P1', 'sage', include_superseded=True, max_privacy_tier="local_only")
        self.assertEqual({r['id'] for r in everything}, {first['id'], second['id']})

    def _http(self, method, url, token=None, body=None, raw=None):
        data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
        parsed = urllib.parse.urlsplit(url)
        headers = {}
        if token:
            headers['Authorization'] = 'Bearer' + ' ' + token
        if data is not None:
            headers['Content-Type'] = 'application/json'
        path = parsed.path or '/'
        if parsed.query:
            path += '?' + parsed.query
        conn = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=5)
        try:
            conn.request(method, path, body=data, headers=headers)
            response = conn.getresponse()
            payload = response.read().decode()
            return response.status, json.loads(payload) if payload else {}
        finally:
            conn.close()

    def test_http_server_auth_identity_binding_and_rpc(self):
        _, _, story = self._hierarchy()
        real_sha = self.store.artifact_content_sha256('story', story['id'])
        tok_human = 'tok_human_main'
        tok_agent = 'tok_agent_main'
        server = create_server(self.store, tokens={tok_human: 'mark', tok_agent: 'codex-1'}, host='127.0.0.1', port=0)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = 'http://127.0.0.1:%d' % server.server_address[1]
        args = {'program_code': 'P1', 'artifact_kind': 'story', 'artifact_id': story['id'], 'target_sha256': real_sha, 'outcome': 'approved', 'verbatim_quote': 'I approve this exactly', 'signer_id': 'mark'}
        try:
            status, body = self._http('GET', base + '/health')
            self.assertEqual(status, 200)
            self.assertTrue(body['ok'])
            status, _ = self._http('GET', base + '/v1/tools', token=tok_agent)
            self.assertEqual(status, 200)
            status, _ = self._http('POST', base + '/v1/rpc', body={'schema_version': 1, 'op': 'list_programs', 'args': {}})
            self.assertEqual(status, 401)
            status, _ = self._http('POST', base + '/v1/rpc', token=tok_agent, body={'schema_version': 1, 'op': 'sign_approval', 'args': args})
            self.assertEqual(status, 403)
            status, body = self._http('POST', base + '/v1/rpc', token=tok_human, body={'schema_version': 1, 'op': 'sign_approval', 'args': args})
            self.assertEqual(status, 200)
            self.assertTrue(body['ok'])
            self.assertEqual(body['result']['signer_id'], 'mark')
            dup = b'{\"schema_version\":1,\"schema_version\":1,\"op\":\"list_programs\",\"args\":{}}'
            status, _ = self._http('POST', base + '/v1/rpc', token=tok_human, raw=dup)
            self.assertEqual(status, 400)
            nan = b'{\"schema_version\":1,\"op\":\"list_programs\",\"args\":{\"limit\":NaN}}'
            status, _ = self._http('POST', base + '/v1/rpc', token=tok_human, raw=nan)
            self.assertEqual(status, 400)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

    def test_http_token_scopes(self):
        s = self.store
        _, _, story = self._hierarchy()
        s.upsert_principal('reader1', 'service', 'Reader One')
        s.upsert_principal('olive', 'po', 'Olive PO')
        s.po_remember('P1', 'sage', 'fact', 'Sage memory entry', provenance='human_authored', privacy_tier='local_only')
        real_sha = s.artifact_content_sha256('story', story['id'])
        reader_secret = 'tok_reader_scope'
        factory_secret = 'tok_factory_scope'
        po_secret = 'tok_po_scope'
        other_po_secret = 'tok_other_po_scope'
        human_secret = 'tok_human_scope'
        tokens = {reader_secret: 'reader1', factory_secret: 'codex-1', po_secret: 'sage', other_po_secret: 'olive', human_secret: 'mark'}
        server = create_server(self.store, tokens=tokens, host='127.0.0.1', port=0)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = 'http://127.0.0.1:%d' % server.server_address[1]
        def rpc(op, args, token):
            return self._http('POST', base + '/v1/rpc', token=token, body={'schema_version': 1, 'op': op, 'args': args})
        try:
            status, body = rpc('list_programs', {}, reader_secret)
            self.assertEqual(status, 200, body)
            status, _ = rpc('create_vision', {'program_code': 'P1', 'title': 'Nope', 'body': 'nope', 'authored_by': 'reader1'}, reader_secret)
            self.assertEqual(status, 403)
            status, _ = rpc('create_story', {'program_code': 'P1', 'vision_id': story['vision_id'], 'title': 'Nope', 'body': 'nope', 'actor_id': 'reader1'}, reader_secret)
            self.assertEqual(status, 403)
            status, body = rpc('list_programs', {}, factory_secret)
            self.assertEqual(status, 200, body)
            approval_args = {'program_code': 'P1', 'artifact_kind': 'story', 'artifact_id': story['id'], 'target_sha256': real_sha, 'outcome': 'approved', 'verbatim_quote': 'forged', 'signer_id': 'codex-1'}
            status, _ = rpc('sign_approval', approval_args, factory_secret)
            self.assertEqual(status, 403)
            status, _ = rpc('create_vision', {'program_code': 'P1', 'title': 'Nope', 'body': 'nope', 'authored_by': 'codex-1'}, factory_secret)
            self.assertEqual(status, 403)
            status, _ = rpc('po_recall', {'program_code': 'P1', 'po_principal_id': 'sage'}, other_po_secret)
            self.assertEqual(status, 403)
            status, _ = rpc('po_remember', {'program_code': 'P1', 'po_principal_id': 'sage', 'kind': 'fact', 'content': 'cross po write'}, other_po_secret)
            self.assertEqual(status, 403)
            status, body = rpc('po_recall', {'program_code': 'P1', 'po_principal_id': 'sage'}, po_secret)
            self.assertEqual(status, 200, body)
            status, body = rpc('po_recall', {'program_code': 'P1', 'po_principal_id': 'sage', 'max_privacy_tier': 'local_only'}, po_secret)
            self.assertEqual(status, 403, body)
            human_args = dict(approval_args, signer_id='mark')
            status, body = rpc('sign_approval', human_args, human_secret)
            self.assertEqual(status, 200, body)
            self.assertTrue(body['ok'])
            self.assertEqual(body['result']['signer_id'], 'mark')
            status, body = rpc('list_programs', {}, human_secret)
            self.assertEqual(status, 200, body)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

    def test_redteam_invariants(self):
        s = self.store
        _, _, story = self._hierarchy()
        with self.assertRaises(LookupError):
            s.sign_approval('P1', 'story', 'missing-artifact-000', SHA, 'approved', 'I approve this exactly', 'mark')
        with self.assertRaises(ValueError):
            s.record_evidence(story['id'], 'test', True, 'inconsistent', recorded_by='codex-1', exit_code=1)
        local_ev = s.record_evidence(story['id'], 'test', True, 'local ok', recorded_by='codex-1')
        with self.assertRaises(ValueError):
            s.record_delivery(story['id'], 'repo', 'abc123', 'prod', status='deployed', evidence_ids=[local_ev['id']])
        tok_human = 'tok_human_redteam'
        server = create_server(self.store, tokens={tok_human: 'mark'}, host='127.0.0.1', port=0)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = 'http://127.0.0.1:%d' % server.server_address[1]
        try:
            status, _ = self._http('POST', base + '/v1/rpc', token=tok_human, raw=b'null')
            self.assertEqual(status, 400)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)


if __name__ == '__main__':
    unittest.main()

"""Transactional PostgreSQL repository for sov-agile."""
from functools import wraps
from threading import RLock
from uuid import uuid4

from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from .db import connect, sha256_canonical, transaction

# Findings addressed: authoritative approval hashes, human acceptance, privacy,
# sprint verbs, story updates, and serialized delivery retries.
# P0 #2: acceptance binds manifests, verification requires a matching cross-family
# review and verified delivery, and done stories reject edits/evidence/deliveries.
# P0 #3: derive review authorship from the bound principal, check delivery family,
# require an active merge actor, and commit invalidation on target SHA mismatch.
# Schema finding: stories.current_version supplies the canonical 'version' field.
# Validation: database tests, test_gate, semgrep, and warning checks were not run.
_INVALIDATED = object()
STORY_TRANSITIONS = {
    'backlog': {'ready', 'in_progress', 'blocked', 'cancelled'},
    'ready': {'backlog', 'in_progress', 'blocked', 'cancelled'},
    'in_progress': {'ready', 'in_review', 'blocked', 'cancelled'},
    'in_review': {'in_progress', 'verified', 'blocked', 'cancelled'},
    'verified': {'done', 'in_progress', 'blocked'},
    'blocked': {'backlog', 'ready', 'in_progress', 'in_review', 'cancelled'},
    'done': set(),
    'cancelled': {'backlog'},
}
APPROVAL_TABLES = {
    'vision': 'visions', 'mvp': 'mvps', 'story': 'stories',
    'decision': 'decisions', 'delivery': 'deliveries', 'sprint': 'sprints',
}
ARTIFACT_FIELDS = {
    'mvp': ('id', 'program_code', 'vision_id', 'vision_version', 'title',
            'success_criteria', 'status'),
    'decision': ('id', 'program_code', 'title', 'rationale', 'alternatives',
                 'status', 'superseded_by', 'decided_by'),
    'delivery': ('id', 'story_id', 'story_version', 'repo', 'commit_sha',
                 'environment', 'status', 'evidence_ids', 'delivered_by'),
    'sprint': ('id', 'program_code', 'goal', 'status', 'budget'),
}
PRIVACY_RANK = {'external_ok': 0, 'external_redacted': 1, 'local_only': 2}


def atomic(method):
    @wraps(method)
    def wrapped(self, *args, **kwargs):
        with self._lock:
            owned = isinstance(self._source, str)
            conn = connect(self._source) if owned else self._source
            try:
                with transaction(conn):
                    with conn.cursor(row_factory=dict_row) as cur:
                        self._cur = cur
                        result = method(self, *args, **kwargs)
            finally:
                self._cur = None
                if owned:
                    conn.close()
            if result is _INVALIDATED:
                raise ValueError('review_target_sha_mismatch')
            return result
    return wrapped


class AgileStore:
    def __init__(self, dsn_or_conn):
        self._source = dsn_or_conn
        self._lock = RLock()
        self._cur = None

    def _all(self, query, params=()):
        self._cur.execute(query, params)
        return self._cur.fetchall()

    def _one(self, query, params=()):
        rows = self._all(query, params)
        if not rows:
            raise LookupError('record_not_found')
        return rows[0]

    def _get(self, table, identifier):
        query = sql.SQL('SELECT * FROM {} WHERE id = %s FOR UPDATE')
        return self._one(query.format(sql.Identifier(table)), (identifier,))

    def _insert(self, table, **fields):
        fields.setdefault('id', uuid4().hex)
        query = sql.SQL('INSERT INTO {} ({}) VALUES ({}) RETURNING *').format(
            sql.Identifier(table),
            sql.SQL(', ').join(map(sql.Identifier, fields)),
            sql.SQL(', ').join(sql.Placeholder() for _ in fields),
        )
        values = [Jsonb(v) if isinstance(v, (dict, list, tuple)) else v
                  for v in fields.values()]
        return self._one(query, values)

    def _scope(self, table, identifier, program_code, vision_id=None):
        row = self._get(table, identifier)
        if row['program_code'] != program_code:
            raise ValueError('program_mismatch')
        if vision_id is not None and row['vision_id'] != vision_id:
            raise ValueError('vision_mismatch')
        return row

    @atomic
    def _principal_kind(self, principal_id):
        rows = self._all('SELECT kind, active FROM principals WHERE id = %s',
                         (principal_id,))
        if not rows or rows[0]['active'] is not True:
            raise PermissionError('active_principal_required')
        return rows[0]['kind']

    @atomic
    def _principal_privacy_ceiling(self, principal_id: str) -> str:
        rows = self._all('SELECT kind, model_family, active FROM principals WHERE id = %s',
                         (principal_id,))
        if not rows or rows[0]['active'] is not True:
            raise PermissionError('active_principal_required')
        return 'local_only' if (rows[0]['kind'] == 'human' or rows[0]['model_family'] == 'local') else 'external_ok'

    def _principal_scope(self, principal_id):
        kind = self._principal_kind(principal_id)
        return {'human': 'human', 'po': 'po', 'agent': 'factory',
                'service': 'factory'}.get(kind, 'reader')

    def _version(self, vision, authored_by, rationale):
        digest = sha256_canonical({'title': vision['title'], 'body': vision['body'],
                                   'version': vision['current_version']})
        self._cur.execute('''INSERT INTO vision_versions
            (vision_id, version, title, body, authored_by, rationale, content_sha256)
            VALUES (%s, %s, %s, %s, %s, %s, %s)''',
            (vision['id'], vision['current_version'], vision['title'], vision['body'],
             authored_by, rationale, digest))
        return vision

    def _artifact_content_sha256(self, artifact_kind, artifact_id):
        if not isinstance(artifact_kind, str) or artifact_kind not in APPROVAL_TABLES:
            raise ValueError('invalid_artifact_kind')
        row = self._get(APPROVAL_TABLES[artifact_kind], artifact_id)
        if artifact_kind == 'vision':
            versions = self._all('''SELECT content_sha256 FROM vision_versions
                WHERE vision_id = %s ORDER BY version DESC LIMIT 1''', (artifact_id,))
            if versions:
                return versions[0]['content_sha256'].lower()
            return sha256_canonical({'title': row['title'], 'body': row['body'],
                                     'version': row['current_version']})
        if artifact_kind == 'story':
            content = {'kind': 'story', 'id': row['id'],
                       'program_code': row['program_code'], 'vision_id': row['vision_id'],
                       'title': row['title'], 'body': row['body'],
                       'version': row['current_version']}
            content['deliveries'] = self._all('''SELECT id, repo, commit_sha,
                environment, status, evidence_ids FROM deliveries
                WHERE story_id = %s ORDER BY created_at, id''', (artifact_id,))
            content['evidence'] = self._all('''SELECT id, kind, passed, story_version,
                environment, exit_code, artifact_sha256, summary FROM evidence
                WHERE story_id = %s ORDER BY created_at, id''', (artifact_id,))
            content['reviews'] = self._all('''SELECT id, target_sha, merge_sha,
                status, author_family, claimed_by, verdict_family FROM review_requests
                WHERE story_id = %s AND status IN ('approved', 'merged')
                ORDER BY created_at, id''', (artifact_id,))
        else:
            content = {'kind': artifact_kind,
                       **{key: row[key] for key in ARTIFACT_FIELDS[artifact_kind]}}
            if artifact_kind == 'sprint':
                content['stories'] = self._all('''SELECT story_id, position
                    FROM sprint_stories WHERE sprint_id = %s
                    ORDER BY position, story_id''', (artifact_id,))
        return sha256_canonical(content)

    @atomic
    def artifact_content_sha256(self, artifact_kind: str, artifact_id: str) -> str:
        return self._artifact_content_sha256(artifact_kind, artifact_id)

    @atomic
    def upsert_principal(self, id: str, kind: str, display_name: str, *,
                         model_family: str = None, charter_commit_sha: str = None,
                         verify_key_ref: str = None, active: bool = True) -> dict:
        return self._one('''INSERT INTO principals
            (id, kind, display_name, model_family, charter_commit_sha, verify_key_ref, active)
            VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT (id) DO UPDATE SET
            kind = EXCLUDED.kind, display_name = EXCLUDED.display_name,
            model_family = EXCLUDED.model_family,
            charter_commit_sha = EXCLUDED.charter_commit_sha,
            verify_key_ref = EXCLUDED.verify_key_ref,
            active = EXCLUDED.active RETURNING *''',
            (id, kind, display_name, model_family, charter_commit_sha, verify_key_ref, active))

    @atomic
    def upsert_program(self, code: str, title: str, *, description: str = '',
                       owner_principal_id: str = None) -> dict:
        return self._one('''INSERT INTO programs
            (code, title, description, owner_principal_id) VALUES (%s, %s, %s, %s)
            ON CONFLICT (code) DO UPDATE SET title = EXCLUDED.title,
            description = EXCLUDED.description,
            owner_principal_id = EXCLUDED.owner_principal_id, updated_at = now()
            RETURNING *''', (code, title, description, owner_principal_id))

    @atomic
    def list_programs(self) -> list:
        return self._all('SELECT * FROM programs ORDER BY code')

    @atomic
    def create_vision(self, program_code: str, title: str, body: str, *,
                      authored_by: str = None, rationale: str = '') -> dict:
        row = self._insert('visions', program_code=program_code, title=title, body=body)
        return self._version(row, authored_by, rationale)

    @atomic
    def revise_vision(self, vision_id: str, title: str, body: str, *,
                      authored_by: str = None, rationale: str = '') -> dict:
        row = self._one('''UPDATE visions SET title = %s, body = %s,
            current_version = current_version + 1, updated_at = now()
            WHERE id = %s RETURNING *''', (title, body, vision_id))
        return self._version(row, authored_by, rationale)

    @atomic
    def list_visions(self, program_code: str = None) -> list:
        return self._all('''SELECT * FROM visions
            WHERE (%s::text IS NULL OR program_code = %s) ORDER BY created_at, id''',
            (program_code, program_code))

    @atomic
    def create_mvp(self, program_code: str, vision_id: str, title: str, *,
                   vision_version: int = None, success_criteria: str = '') -> dict:
        vision = self._scope('visions', vision_id, program_code)
        version = vision['current_version'] if vision_version is None else vision_version
        return self._insert('mvps', program_code=program_code, vision_id=vision_id,
                            vision_version=version, title=title, success_criteria=success_criteria)

    @atomic
    def list_mvps(self, program_code: str = None) -> list:
        return self._all('''SELECT * FROM mvps
            WHERE (%s::text IS NULL OR program_code = %s) ORDER BY created_at, id''',
            (program_code, program_code))

    def _event(self, story, event_type, actor_id, correlation_id, payload):
        self._cur.execute('''INSERT INTO story_events
            (story_id, version, event_type, actor_id, correlation_id, payload)
            VALUES (%s, %s, %s, %s, %s, %s)''',
            (story['id'], story['current_version'], event_type, actor_id,
             correlation_id, Jsonb(payload)))

    def _create_story(self, program_code, vision_id, title, body, actor_id=None,
                      correlation_id=None, **fields):
        self._scope('visions', vision_id, program_code)
        for key, table in (('mvp_id', 'mvps'), ('parent_story_id', 'stories')):
            if fields.get(key) is not None:
                self._scope(table, fields[key], program_code, vision_id)
        story = self._insert('stories', program_code=program_code, vision_id=vision_id,
                             title=title, body=body, **fields)
        self._event(story, 'created', actor_id, correlation_id, {'status': 'backlog'})
        return story

    @atomic
    def create_story(self, program_code: str, vision_id: str, title: str, body: str, *,
                     mvp_id: str = None, parent_story_id: str = None, tier: str = 'now',
                     labels: list = (), accountable_po_id: str = None,
                     actor_id: str = None, correlation_id: str = None) -> dict:
        return self._create_story(program_code, vision_id, title, body, actor_id,
            correlation_id, mvp_id=mvp_id, parent_story_id=parent_story_id,
            tier=tier, labels=list(labels), accountable_po_id=accountable_po_id)

    @atomic
    def update_story(self, story_id: str, *, title: str = None, body: str = None,
                     tier: str = None, labels: list = None, actor_id: str = None,
                     correlation_id: str = None) -> dict:
        changes = {key: value for key, value in
                   (('title', title), ('body', body), ('tier', tier), ('labels', labels))
                   if value is not None}
        for value in (title, body):
            if value is not None and not isinstance(value, str):
                raise ValueError('invalid_story_content')
        if tier is not None and tier not in ('now', 'next', 'later'):
            raise ValueError('invalid_tier')
        if labels is not None and (not isinstance(labels, (list, tuple)) or
                                   any(not isinstance(label, str) for label in labels)):
            raise ValueError('invalid_labels')
        if labels is not None:
            changes['labels'] = list(labels)
        story = self._get('stories', story_id)
        if story['status'] == 'done':
            raise PermissionError('done_story_immutable')
        assignments = [sql.SQL('{} = %s').format(sql.Identifier(key)) for key in changes]
        assignments.extend((sql.SQL('current_version = current_version + 1'),
                            sql.SQL('updated_at = now()')))
        values = [Jsonb(value) if key == 'labels' else value
                  for key, value in changes.items()]
        row = self._one(sql.SQL('UPDATE stories SET {} WHERE id = %s RETURNING *').format(
            sql.SQL(', ').join(assignments)), (*values, story_id))
        self._event(row, 'updated', actor_id, correlation_id, changes)
        return row

    @atomic
    def transition_story(self, story_id: str, new_status: str, *, actor_id: str = None,
                         reason: str = '', correlation_id: str = None) -> dict:
        old = self._get('stories', story_id)
        if not isinstance(new_status, str) or new_status not in STORY_TRANSITIONS.get(old['status'], set()):
            raise ValueError('invalid_story_transition')
        if new_status == 'verified':
            reviews = self._all('''SELECT r.id FROM review_requests AS r
                JOIN principals AS p ON p.id = r.claimed_by
                JOIN deliveries AS d ON d.story_id = r.story_id
                WHERE r.story_id = %s
                  AND r.status IN ('approved', 'merged')
                  AND p.active = TRUE
                  AND p.model_family IS NOT NULL
                  AND p.model_family <> r.author_family
                  AND d.status = 'verified'
                  AND (d.commit_sha = r.target_sha OR
                       (r.merge_sha IS NOT NULL AND d.commit_sha = r.merge_sha))
                LIMIT 1 FOR SHARE OF r, p, d''', (story_id,))
            if not reviews:
                raise PermissionError('approved_review_and_delivery_required')
        if new_status == 'done':
            digest = self._artifact_content_sha256('story', story_id)
            approvals = self._all('''SELECT a.id FROM approvals AS a
                JOIN principals AS p ON p.id = a.signer_id
                WHERE a.artifact_kind = 'story' AND a.artifact_id = %s
                  AND a.outcome = 'approved' AND a.target_sha256 = %s
                  AND p.kind = 'human' AND p.active = TRUE
                LIMIT 1 FOR SHARE OF a, p''', (story_id, digest))
            if not approvals:
                raise PermissionError('human_acceptance_required')
        row = self._one('''UPDATE stories SET status = %s,
            current_version = current_version + 1, updated_at = now()
            WHERE id = %s RETURNING *''', (new_status, story_id))
        self._event(row, 'status_changed', actor_id, correlation_id,
                    {'from': old['status'], 'to': new_status, 'reason': reason})
        return row

    @atomic
    def rank_stories(self, program_code: str, ordered_story_ids: list) -> list:
        if len(set(ordered_story_ids)) != len(ordered_story_ids):
            raise ValueError('duplicate_story_ids')
        for identifier in sorted(ordered_story_ids):
            self._scope('stories', identifier, program_code)
        return [self._one('''UPDATE stories SET rank = %s, updated_at = now()
            WHERE id = %s RETURNING *''', (position * 10, identifier))
            for position, identifier in enumerate(ordered_story_ids, 1)]

    @atomic
    def story_history(self, story_id: str) -> dict:
        result = {'story': self._get('stories', story_id)}
        for table in ('story_events', 'evidence', 'deliveries'):
            result[table] = self._all(sql.SQL('SELECT * FROM {} WHERE story_id = %s '
                'ORDER BY created_at, id').format(sql.Identifier(table)), (story_id,))
        result['approvals'] = self._all('''SELECT * FROM approvals WHERE
            (artifact_kind = 'story' AND artifact_id = %s) OR
            (artifact_kind = 'delivery' AND artifact_id IN
                (SELECT id FROM deliveries WHERE story_id = %s)) ORDER BY created_at, id''',
            (story_id, story_id))
        return result

    @atomic
    def query_backlog(self, *, program_code: str = None, status: str = None,
                      tier: str = None, search_text: str = None,
                      include_orphans: bool = False) -> list:
        source = 'stories s LEFT JOIN feature_orphans o ON o.id = s.id' if include_orphans else 'stories s'
        projection = 's.*, (o.id IS NOT NULL) AS is_orphan' if include_orphans else 's.*'
        clauses, values = [], []
        for column, value in (('program_code', program_code), ('status', status), ('tier', tier)):
            if value is not None:
                clauses.append('s.' + column + ' = %s')
                values.append(value)
        if search_text is not None:
            clauses.append("s.search_tsv @@ plainto_tsquery('english', %s)")
            values.append(search_text)
        where = ' AND '.join(clauses) or 'TRUE'
        return self._all(f'SELECT {projection} FROM {source} WHERE {where} ORDER BY s.rank, s.id', values)

    @atomic
    def plan_sprint(self, program_code: str, goal: str, story_ids: list, *, budget: dict = None) -> dict:
        if len(set(story_ids)) != len(story_ids):
            raise ValueError('duplicate_story_ids')
        for identifier in sorted(story_ids):
            self._scope('stories', identifier, program_code)
        sprint = self._insert('sprints', program_code=program_code, goal=goal, budget=budget or {})
        for position, identifier in enumerate(story_ids, 1):
            self._cur.execute('INSERT INTO sprint_stories (sprint_id, story_id, position) VALUES (%s, %s, %s)',
                              (sprint['id'], identifier, position))
        return sprint

    @atomic
    def list_sprints(self, program_code: str = None) -> list:
        return self._all('''SELECT * FROM sprints
            WHERE (%s::text IS NULL OR program_code = %s) ORDER BY created_at, id''',
            (program_code, program_code))

    def _transition_sprint(self, sprint_id, expected, status):
        row = self._get('sprints', sprint_id)
        if row['status'] not in (expected if isinstance(expected, tuple) else (expected,)):
            raise ValueError('invalid_sprint_transition')
        return self._one('UPDATE sprints SET status = %s WHERE id = %s RETURNING *',
                         (status, sprint_id))

    @atomic
    def pause_sprint(self, sprint_id: str, *, reason: str = '') -> dict:
        return self._transition_sprint(sprint_id, ('planned', 'active'), 'paused')

    @atomic
    def resume_sprint(self, sprint_id: str, *, reason: str = '') -> dict:
        return self._transition_sprint(sprint_id, 'paused', 'active')

    @atomic
    def close_sprint(self, sprint_id: str) -> dict:
        return self._one("UPDATE sprints SET status = 'closed', closed_at = COALESCE(closed_at, now()) WHERE id = %s RETURNING *", (sprint_id,))

    @atomic
    def record_evidence(self, story_id: str, kind: str, passed: bool, summary: str, *,
                        story_version: int = None, environment: str = 'local', exit_code: int = None,
                        artifact_sha256: str = None, details: dict = None,
                        recorded_by: str = None, correlation_id: str = None) -> dict:
        story = self._get('stories', story_id)
        if story['status'] == 'done':
            raise PermissionError('done_story_immutable')
        version = story['current_version'] if story_version is None else story_version
        if type(passed) is not bool or type(version) is not int or not 1 <= version <= story['current_version']:
            raise ValueError('invalid_evidence')
        if passed and exit_code is not None and exit_code != 0:
            raise ValueError('passed_evidence_requires_zero_exit_code')
        return self._insert('evidence', story_id=story_id, kind=kind, passed=passed, summary=summary,
            story_version=version, environment=environment, exit_code=exit_code,
            artifact_sha256=artifact_sha256, details=details or {}, recorded_by=recorded_by,
            correlation_id=correlation_id)

    @atomic
    def record_delivery(self, story_id: str, repo: str, commit_sha: str, environment: str, *,
                        status: str = 'verified', evidence_ids: list = (),
                        correlation_id: str = None, delivered_by: str = None) -> dict:
        # Locking the story serializes retries across store instances and processes.
        story = self._get('stories', story_id)
        if story['status'] == 'done':
            raise PermissionError('done_story_immutable')
        existing = self._all('''SELECT * FROM deliveries WHERE story_id = %s
            AND repo = %s AND commit_sha = %s AND environment = %s FOR UPDATE''',
            (story_id, repo, commit_sha, environment))
        if existing:
            if existing[0]['status'] != status:
                raise ValueError('delivery_status_conflict')
            return existing[0]
        ids = list(dict.fromkeys(evidence_ids))
        evidence = self._all('SELECT * FROM evidence WHERE id = ANY(%s::text[]) FOR SHARE', (ids,))
        if status in ('verified', 'deployed'):
            if not ids or len(evidence) != len(ids) or any(e['passed'] is not True for e in evidence):
                raise ValueError('passing_evidence_required')
            if any(e['story_id'] != story_id or e['story_version'] != story['current_version'] for e in evidence):
                raise ValueError('evidence_story_version_mismatch')
            if environment == 'prod' and not any(e['environment'] in ('uat', 'prod') for e in evidence):
                raise ValueError('prod_delivery_requires_non_local_evidence')
        return self._insert('deliveries', story_id=story_id, story_version=story['current_version'],
            repo=repo, commit_sha=commit_sha, environment=environment, status=status,
            evidence_ids=ids, correlation_id=correlation_id, delivered_by=delivered_by)

    @atomic
    def record_decision(self, program_code: str, title: str, rationale: str, *, alternatives: str = '',
                        status: str = 'active', superseded_by: str = None, decided_by: str = None) -> dict:
        return self._insert('decisions', program_code=program_code, title=title, rationale=rationale,
            alternatives=alternatives, status=status, superseded_by=superseded_by, decided_by=decided_by)

    @atomic
    def sign_approval(self, program_code: str, artifact_kind: str, artifact_id: str,
                      target_sha256: str = None, outcome: str = 'approved',
                      verbatim_quote: str = '', signer_id: str = '', *, signature: str = '') -> dict:
        if not isinstance(verbatim_quote, str) or not verbatim_quote.strip():
            raise ValueError('verbatim_quote_required')
        if outcome not in ('approved', 'rejected'):
            raise ValueError('invalid_approval_outcome')
        server_sha = self._artifact_content_sha256(artifact_kind, artifact_id)
        if target_sha256 is not None and target_sha256 != '':
            if not isinstance(target_sha256, str) or target_sha256.lower() != server_sha:
                raise ValueError('content_sha_mismatch')
        artifact = self._get(APPROVAL_TABLES[artifact_kind], artifact_id)
        if artifact_kind == 'delivery':
            artifact = self._get('stories', artifact['story_id'])
        if artifact['program_code'] != program_code:
            raise ValueError('artifact_program_mismatch')
        signers = self._all('SELECT * FROM principals WHERE id = %s FOR SHARE', (signer_id,))
        if not signers or signers[0]['kind'] != 'human' or signers[0]['active'] is not True:
            raise PermissionError('human_signer_required')
        return self._insert('approvals', program_code=program_code, artifact_kind=artifact_kind,
            artifact_id=artifact_id, target_sha256=server_sha, outcome=outcome,
            verbatim_quote=verbatim_quote, signer_id=signer_id, signature=signature)

    @atomic
    def request_review(self, story_id: str, target_sha: str, *,
                       author_id: str = None,
                       required_reviewer_family: str = None) -> dict:
        if not isinstance(target_sha, str) or not target_sha.strip():
            raise ValueError('target_sha_required')
        authors = self._all(
            'SELECT kind, model_family, active FROM principals WHERE id = %s FOR SHARE',
            (author_id,))
        if not authors or authors[0]['active'] is not True or not authors[0]['model_family']:
            raise PermissionError('active_author_family_required')
        author = authors[0]
        author_family = author['model_family']
        deliveries = self._all('''SELECT p.model_family FROM deliveries AS d
            JOIN principals AS p ON p.id = d.delivered_by
            WHERE d.story_id = %s AND d.commit_sha = %s
              AND p.model_family IS NOT NULL''', (story_id, target_sha))
        if any(row['model_family'] != author_family for row in deliveries):
            raise PermissionError('delivery_author_family_mismatch')
        if required_reviewer_family == author_family:
            raise ValueError('invalid_reviewer_family')
        return self._insert('review_requests', story_id=story_id, target_sha=target_sha,
            author_family=author_family, required_reviewer_family=required_reviewer_family)

    def _reviewer(self, review, reviewer_id):
        principal = self._get('principals', reviewer_id)
        family = principal['model_family']
        if family == review['author_family']:
            raise PermissionError('same_family_review_forbidden')
        if not principal['active'] or not family:
            raise PermissionError('active_reviewer_family_required')
        if review['required_reviewer_family'] not in (None, family):
            raise PermissionError('required_reviewer_family_mismatch')
        return family

    @atomic
    def claim_review(self, review_id: str, reviewer_id: str, *, lease_minutes: int = 30) -> dict:
        if type(lease_minutes) is not int or lease_minutes <= 0:
            raise ValueError('invalid_lease_minutes')
        review = self._get('review_requests', review_id)
        self._reviewer(review, reviewer_id)
        rows = self._all('''UPDATE review_requests SET status = 'claimed', claimed_by = %s,
            claim_expires_at = now() + %s * interval '1 minute', updated_at = now()
            WHERE id = %s AND status IN ('open', 'claimed')
            AND (status = 'open' OR claim_expires_at < now()) RETURNING *''',
            (reviewer_id, lease_minutes, review_id))
        if not rows:
            raise ValueError('review_unavailable')
        return rows[0]

    @atomic
    def record_review_verdict(self, review_id: str, reviewer_id: str, verdict: str,
                              summary: str, *, findings: list = ()) -> dict:
        review = self._get('review_requests', review_id)
        family = self._reviewer(review, reviewer_id)
        if verdict not in ('approved', 'changes_requested'):
            raise ValueError('invalid_review_verdict')
        rows = self._all('''UPDATE review_requests SET status = %s, verdict_family = %s,
            verdict_summary = %s, findings = %s, claim_expires_at = NULL, updated_at = now()
            WHERE id = %s AND status = 'claimed' AND claimed_by = %s
            AND claim_expires_at > now() RETURNING *''',
            (verdict, family, summary, Jsonb(list(findings)), review_id, reviewer_id))
        if not rows:
            raise PermissionError('active_review_claim_required')
        return rows[0]

    @atomic
    def record_review_merge(self, review_id: str, merge_sha: str, *,
                            current_target_sha: str, actor_id: str = None) -> dict:
        if not isinstance(current_target_sha, str) or not current_target_sha.strip():
            raise ValueError('current_target_sha_required')
        if not isinstance(merge_sha, str) or not merge_sha.strip():
            raise ValueError('merge_sha_required')
        actors = self._all(
            'SELECT kind, model_family, active FROM principals WHERE id = %s FOR SHARE',
            (actor_id,))
        if not actors or actors[0]['active'] is not True:
            raise PermissionError('active_actor_required')
        actor = actors[0]
        review = self._get('review_requests', review_id)
        if actor['kind'] == 'agent' and actor['model_family'] == review['author_family']:
            raise PermissionError('same_family_merge_forbidden')
        if current_target_sha != review['target_sha']:
            self._cur.execute("UPDATE review_requests SET status = 'invalidated', claim_expires_at = NULL, updated_at = now() WHERE id = %s", (review_id,))
            return _INVALIDATED
        if review['status'] != 'approved':
            raise ValueError('approved_review_required')
        return self._one("UPDATE review_requests SET status = 'merged', merge_sha = %s, updated_at = now() WHERE id = %s RETURNING *", (merge_sha, review_id))

    @atomic
    def record_observation(self, delivery_id: str, kind: str, summary: str, *, severity: str = 'info',
                           details: dict = None, recorded_by: str = None) -> dict:
        return self._insert('deployment_observations', delivery_id=delivery_id, kind=kind,
            summary=summary, severity=severity, details=details or {}, recorded_by=recorded_by)

    @atomic
    def propose_feedback_story(self, observation_id: str, title: str, body: str, *, actor_id: str = None) -> dict:
        observation = self._get('deployment_observations', observation_id)
        if observation['proposed_story_id'] is not None:
            return self._get('stories', observation['proposed_story_id'])
        delivery = self._get('deliveries', observation['delivery_id'])
        source = self._get('stories', delivery['story_id'])
        story = self._create_story(source['program_code'], source['vision_id'], title, body,
            actor_id=actor_id, parent_story_id=source['id'], mvp_id=source['mvp_id'])
        self._cur.execute('UPDATE deployment_observations SET proposed_story_id = %s WHERE id = %s', (story['id'], observation_id))
        return story

    @atomic
    def po_remember(self, program_code: str, po_principal_id: str, entry_kind: str, content: str, *,
                    provenance: str = 'agent_summarized', privacy_tier: str = 'local_only',
                    source_ref: str = '', supersedes_id: str = None) -> dict:
        if supersedes_id is not None:
            previous = self._scope('po_memory', supersedes_id, program_code)
            if previous['po_principal_id'] != po_principal_id or previous['superseded_by'] is not None:
                raise ValueError('invalid_memory_supersession')
        memory = self._insert('po_memory', program_code=program_code, po_principal_id=po_principal_id,
            entry_kind=entry_kind, content=content, provenance=provenance,
            privacy_tier=privacy_tier, source_ref=source_ref)
        if supersedes_id is not None:
            self._cur.execute('UPDATE po_memory SET superseded_by = %s WHERE id = %s', (memory['id'], supersedes_id))
        return memory

    @atomic
    def po_recall(self, program_code: str, po_principal_id: str, *, limit: int = 20,
                  include_superseded: bool = False, max_privacy_tier: str = 'external_ok') -> list:
        if type(limit) is not int or limit < 0:
            raise ValueError('invalid_limit')
        if not isinstance(max_privacy_tier, str) or max_privacy_tier not in PRIVACY_RANK:
            raise ValueError('invalid_privacy_tier')
        return self._all('''SELECT * FROM po_memory
            WHERE program_code = %s AND po_principal_id = %s
              AND (%s OR superseded_by IS NULL)
              AND CASE privacy_tier
                  WHEN 'external_ok' THEN 0 WHEN 'external_redacted' THEN 1
                  WHEN 'local_only' THEN 2 ELSE 3 END <= %s
            ORDER BY created_at DESC, id DESC LIMIT %s''',
            (program_code, po_principal_id, include_superseded,
             PRIVACY_RANK[max_privacy_tier], limit))

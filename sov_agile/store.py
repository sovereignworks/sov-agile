"""Transactional PostgreSQL repository for sov-agile."""
from threading import RLock
from uuid import uuid4

from psycopg import sql
from psycopg.types.json import Jsonb

from .db import sha256_canonical
from .spec_lint import lint_story_body
from .store_governance import (
    APPROVAL_TABLES,
    ARTIFACT_FIELDS,
    PRIVACY_RANK,
    STORY_TRANSITIONS,
    GovernanceStoreMixin,
    atomic,
)
from .store_planning import PLANNING_KINDS, PLANNING_STATUSES, PlanningStoreMixin

__all__ = [
    "APPROVAL_TABLES",
    "ARTIFACT_FIELDS",
    "PLANNING_KINDS",
    "PLANNING_STATUSES",
    "PRIVACY_RANK",
    "STORY_TRANSITIONS",
    "AgileStore",
]


def _compute_depends_on_open(rows: list[dict], statuses: dict[str, str]) -> list[dict]:
    out: list[dict] = []
    for row in rows:
        deps = row.get('depends_on') if isinstance(row.get('depends_on'), list) else []
        open_deps = [d for d in deps if statuses.get(str(d)) not in ('verified', 'done')]
        out.append({**row, 'depends_on_open': open_deps})
    return out


class AgileStore(PlanningStoreMixin, GovernanceStoreMixin):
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
                         model_family: str | None = None, charter_commit_sha: str | None = None,
                         verify_key_ref: str | None = None, active: bool = True) -> dict:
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
                       owner_principal_id: str | None = None) -> dict:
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
                      authored_by: str | None = None, rationale: str = '') -> dict:
        row = self._insert('visions', program_code=program_code, title=title, body=body)
        return self._version(row, authored_by, rationale)

    @atomic
    def revise_vision(self, vision_id: str, title: str, body: str, *,
                      authored_by: str | None = None, rationale: str = '') -> dict:
        row = self._one('''UPDATE visions SET title = %s, body = %s,
            current_version = current_version + 1, updated_at = now()
            WHERE id = %s RETURNING *''', (title, body, vision_id))
        return self._version(row, authored_by, rationale)

    @atomic
    def list_visions(self, program_code: str | None = None) -> list:
        return self._all('''SELECT * FROM visions
            WHERE (%s::text IS NULL OR program_code = %s) ORDER BY created_at, id''',
            (program_code, program_code))

    @atomic
    def create_mvp(self, program_code: str, vision_id: str, title: str, *,
                   vision_version: int | None = None, success_criteria: str = '') -> dict:
        vision = self._scope('visions', vision_id, program_code)
        version = vision['current_version'] if vision_version is None else vision_version
        return self._insert('mvps', program_code=program_code, vision_id=vision_id,
                            vision_version=version, title=title, success_criteria=success_criteria)

    @atomic
    def list_mvps(self, program_code: str | None = None) -> list:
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

    def _lock_program_depends(self, program_code: str) -> None:
        self._one(
            'SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))',
            (f'sov_agile:depends_on:{program_code}',),
        )

    def _load_program_depends_map(self, program_code: str) -> dict[str, list[str]]:
        rows = self._all(
            'SELECT id, depends_on FROM stories WHERE program_code = %s',
            (program_code,),
        )
        return {
            str(r['id']): list(r['depends_on'])
            for r in rows
            if isinstance(r.get('depends_on'), list)
        }

    def _assert_no_dependency_cycle(self, self_id: str, new_deps: list[str], program_code: str) -> None:
        if not new_deps:
            return
        graph = self._load_program_depends_map(program_code)
        stack = list(new_deps)
        visited: set[str] = set()
        while stack:
            cur = stack.pop()
            if cur == self_id:
                raise ValueError('dependency_cycle_forbidden')
            if cur in visited:
                continue
            visited.add(cur)
            stack.extend(graph.get(cur) or ())

    def _validate_depends_on(self, depends_on, program_code: str, *, self_id: str | None = None) -> list[str] | None:
        if depends_on is None:
            return None
        if not isinstance(depends_on, (list, tuple)):
            raise TypeError('invalid_depends_on')
        cleaned: list[str] = []
        seen: set[str] = set()
        for item in depends_on:
            if not isinstance(item, str) or not item.strip():
                raise ValueError('invalid_depends_on_item')
            dep_id = item.strip()
            if self_id is not None and dep_id == self_id:
                raise ValueError('self_dependency_forbidden')
            if dep_id not in seen:
                seen.add(dep_id)
                cleaned.append(dep_id)
        for dep_id in sorted(seen):
            self._scope('stories', dep_id, program_code)
        if self_id is not None:
            self._assert_no_dependency_cycle(self_id, cleaned, program_code)
        return cleaned

    @atomic
    def create_story(self, program_code: str, vision_id: str, title: str, body: str, *,
                     mvp_id: str | None = None, parent_story_id: str | None = None, tier: str = 'now',
                     labels: list = (), depends_on: list | None = None, accountable_po_id: str | None = None,
                     actor_id: str | None = None, correlation_id: str | None = None) -> dict:
        if depends_on is not None:
            self._lock_program_depends(program_code)
        deps = self._validate_depends_on(depends_on, program_code)
        return self._create_story(program_code, vision_id, title, body, actor_id,
            correlation_id, mvp_id=mvp_id, parent_story_id=parent_story_id,
            tier=tier, labels=list(labels), depends_on=deps, accountable_po_id=accountable_po_id)

    @atomic
    def update_story(self, story_id: str, *, title: str | None = None, body: str | None = None,
                     tier: str | None = None, labels: list | None = None,
                     depends_on: list | None = None, actor_id: str | None = None,
                     correlation_id: str | None = None) -> dict:
        changes = {key: value for key, value in
                   (('title', title), ('body', body), ('tier', tier), ('labels', labels), ('depends_on', depends_on))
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
        locked_prog: str | None = None
        if depends_on is not None:
            prog_rows = self._all('SELECT program_code FROM stories WHERE id = %s', (story_id,))
            if prog_rows:
                locked_prog = str(prog_rows[0]['program_code'])
                self._lock_program_depends(locked_prog)
        story = self._get('stories', story_id)
        if locked_prog is not None and str(story['program_code']) != locked_prog:
            raise ValueError('story_program_changed')
        if story['status'] == 'done':
            raise PermissionError('done_story_immutable')
        if depends_on is not None:
            changes['depends_on'] = self._validate_depends_on(depends_on, story['program_code'], self_id=story_id)
        assignments = [sql.SQL('{} = %s').format(sql.Identifier(key)) for key in changes]
        assignments.extend((sql.SQL('current_version = current_version + 1'),
                            sql.SQL('updated_at = now()')))
        values = [Jsonb(value) if (key in ('labels', 'depends_on') and value is not None) else value
                  for key, value in changes.items()]
        row = self._one(sql.SQL('UPDATE stories SET {} WHERE id = %s RETURNING *').format(
            sql.SQL(', ').join(assignments)), (*values, story_id))
        self._event(row, 'updated', actor_id, correlation_id, changes)
        return row

    @atomic
    def transition_story(self, story_id: str, new_status: str, *, actor_id: str | None = None,
                         reason: str = '', correlation_id: str | None = None) -> dict:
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
        result['reviews'] = self._all('''SELECT * FROM review_requests WHERE story_id = %s
            ORDER BY created_at, id''', (story_id,))
        result['observations'] = self._all('''SELECT * FROM deployment_observations
            WHERE delivery_id IN (SELECT id FROM deliveries WHERE story_id = %s)
            ORDER BY created_at, id''', (story_id,))
        result['approvals'] = self._all('''SELECT * FROM approvals WHERE
            (artifact_kind = 'story' AND artifact_id = %s) OR
            (artifact_kind = 'delivery' AND artifact_id IN
                (SELECT id FROM deliveries WHERE story_id = %s)) ORDER BY created_at, id''',
            (story_id, story_id))
        return result

    @atomic
    def query_backlog(self, *, program_code: str | None = None, status: str | None = None,
                      tier: str | None = None, search_text: str | None = None,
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
    def plan_sprint(self, program_code: str, goal: str, story_ids: list, *, budget: dict | None = None) -> dict:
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
    def list_sprints(self, program_code: str | None = None) -> list:
        return self._all('''SELECT * FROM sprints
            WHERE (%s::text IS NULL OR program_code = %s) ORDER BY created_at, id''',
            (program_code, program_code))

    def _attach_depends_on_open(self, rows: list[dict]) -> list[dict]:
        all_dep_ids = sorted({
            str(dep_id)
            for row in rows
            if isinstance(row.get('depends_on'), list)
            for dep_id in row['depends_on']
            if isinstance(dep_id, str) and dep_id
        })
        statuses: dict[str, str] = {}
        if all_dep_ids:
            dep_rows = self._all('SELECT id, status FROM stories WHERE id = ANY(%s)', (all_dep_ids,))
            statuses = {str(r['id']): str(r['status']) for r in dep_rows}
        return _compute_depends_on_open(rows, statuses)

    @atomic
    def list_sprint_stories(self, sprint_id: str) -> list:
        self._get('sprints', sprint_id)
        rows = self._all('''SELECT ss.position, s.* FROM sprint_stories ss
            JOIN stories s ON s.id = ss.story_id
            WHERE ss.sprint_id = %s ORDER BY ss.position, s.id''', (sprint_id,))
        return self._attach_depends_on_open(rows)

    @atomic
    def lint_story(self, story_id: str) -> dict:
        row = self._get('stories', story_id)
        report = lint_story_body(row['title'], row['body'])
        return {'story_id': row['id'], 'status': row['status'], **report}

    def _transition_sprint(self, sprint_id, expected, status):
        row = self._get('sprints', sprint_id)
        if row['status'] not in (expected if isinstance(expected, tuple) else (expected,)):
            raise ValueError('invalid_sprint_transition')
        if status == 'active':
            return self._one("UPDATE sprints SET status = 'active', started_at = COALESCE(started_at, now()) WHERE id = %s RETURNING *", (sprint_id,))
        return self._one('UPDATE sprints SET status = %s WHERE id = %s RETURNING *',
                         (status, sprint_id))

    @atomic
    def start_sprint(self, sprint_id: str) -> dict:
        return self._transition_sprint(sprint_id, 'planned', 'active')

    @atomic
    def pause_sprint(self, sprint_id: str, *, reason: str = '') -> dict:
        return self._transition_sprint(sprint_id, ('planned', 'active'), 'paused')

    @atomic
    def resume_sprint(self, sprint_id: str, *, reason: str = '') -> dict:
        return self._transition_sprint(sprint_id, 'paused', 'active')

    @atomic
    def close_sprint(self, sprint_id: str) -> dict:
        return self._one("UPDATE sprints SET status = 'closed', closed_at = COALESCE(closed_at, now()) WHERE id = %s RETURNING *", (sprint_id,))

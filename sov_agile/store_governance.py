"""Governance operations and shared transaction support for the agile store."""
from functools import wraps

from psycopg.rows import dict_row
from datetime import datetime
from psycopg.types.json import Jsonb

from .db import connect, transaction
from .inbox_policy import (
    fetch_handoff_counts,
    reject_secret_text,
    validate_active_recipient,
)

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
                with transaction(conn), conn.cursor(row_factory=dict_row) as cur:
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


class GovernanceStoreMixin:
    @atomic
    def record_evidence(self, story_id: str, kind: str, passed: bool, summary: str, *,
                        story_version: int | None = None, environment: str = 'local', exit_code: int | None = None,
                        artifact_sha256: str | None = None, details: dict | None = None,
                        recorded_by: str | None = None, correlation_id: str | None = None) -> dict:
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
                        correlation_id: str | None = None, delivered_by: str | None = None) -> dict:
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
                        status: str = 'active', superseded_by: str | None = None, decided_by: str | None = None) -> dict:
        return self._insert('decisions', program_code=program_code, title=title, rationale=rationale,
            alternatives=alternatives, status=status, superseded_by=superseded_by, decided_by=decided_by)

    @atomic
    def sign_approval(self, program_code: str, artifact_kind: str, artifact_id: str,
                      target_sha256: str | None = None, outcome: str = 'approved',
                      verbatim_quote: str = '', signer_id: str = '', *, signature: str = '') -> dict:
        if not isinstance(verbatim_quote, str) or not verbatim_quote.strip():
            raise ValueError('verbatim_quote_required')
        if outcome not in ('approved', 'rejected'):
            raise ValueError('invalid_approval_outcome')
        server_sha = self._artifact_content_sha256(artifact_kind, artifact_id)
        if (
            target_sha256 is not None and target_sha256 != ''
            and (not isinstance(target_sha256, str) or target_sha256.lower() != server_sha)
        ):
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
                       author_id: str | None = None,
                       required_reviewer_family: str | None = None) -> dict:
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
            claim_expires_at = clock_timestamp() + %s * interval '1 minute', updated_at = clock_timestamp()
            WHERE id = %s AND status IN ('open', 'claimed')
            AND (status = 'open' OR claim_expires_at < clock_timestamp()) RETURNING *''',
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
            verdict_summary = %s, findings = %s, claim_expires_at = NULL, updated_at = clock_timestamp()
            WHERE id = %s AND status = 'claimed' AND claimed_by = %s
            AND claim_expires_at > clock_timestamp() RETURNING *''',
            (verdict, family, summary, Jsonb(list(findings)), review_id, reviewer_id))
        if not rows:
            raise PermissionError('active_review_claim_required')
        return rows[0]

    @atomic
    def record_review_merge(self, review_id: str, merge_sha: str, *,
                            current_target_sha: str, actor_id: str | None = None) -> dict:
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
        if review['status'] != 'approved':
            raise ValueError('approved_review_required')
        if current_target_sha != review['target_sha']:
            self._cur.execute("UPDATE review_requests SET status = 'invalidated', claim_expires_at = NULL, updated_at = clock_timestamp() WHERE id = %s", (review_id,))
            return _INVALIDATED
        return self._one("UPDATE review_requests SET status = 'merged', merge_sha = %s, updated_at = clock_timestamp() WHERE id = %s RETURNING *", (merge_sha, review_id))

    @atomic
    def record_observation(self, delivery_id: str, kind: str, summary: str, *, severity: str = 'info',
                           details: dict | None = None, recorded_by: str | None = None) -> dict:
        return self._insert('deployment_observations', delivery_id=delivery_id, kind=kind,
            summary=summary, severity=severity, details=details or {}, recorded_by=recorded_by)

    @atomic
    def propose_feedback_story(self, observation_id: str, title: str, body: str, *, actor_id: str | None = None) -> dict:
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
                    source_ref: str = '', supersedes_id: str | None = None) -> dict:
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

    @atomic
    def post_handoff(
        self,
        recipient: str,
        topic: str,
        body: str,
        *,
        ref_id: str = '',
        needs_human_approval: bool = False,
        sender_id: str | None = None,
    ) -> dict:
        """Record a caller-authenticated handoff to a named principal or 'all'."""
        if not sender_id or not sender_id.strip():
            raise PermissionError('authenticated_principal_required')
        rec = recipient.strip()
        top = topic.strip()
        txt = body.strip()
        if not rec or not top or not txt:
            raise ValueError('invalid_handoff_fields')
        reject_secret_text(('topic', top), ('body', txt))
        canonical_rec = validate_active_recipient(self._cur, rec)
        return self._insert(
            'agent_handoffs',
            sender_id=sender_id,
            recipient=canonical_rec,
            topic=top,
            body=txt,
            ref_id=(ref_id or '').strip(),
            needs_human_approval=bool(needs_human_approval),
        )

    def _lookup_principal_kind(self, principal_id: str) -> str:
        rows = self._all('SELECT kind, active FROM principals WHERE id = %s', (principal_id,))
        if not rows or rows[0]['active'] is not True:
            raise PermissionError('active_principal_required')
        return rows[0]['kind']

    @atomic
    def list_handoffs(
        self,
        *,
        recipient: str | None = None,
        status: str | None = None,
        ref_id: str | None = None,
        since_change_xid: str | None = None,
        after_id: str | None = None,
        limit: int = 50,
        actor_id: str | None = None,
    ) -> list:
        if type(limit) is not int or limit < 0 or limit > 200:
            raise ValueError('invalid_limit')
        if status is not None and status not in ('open', 'acked', 'replied', 'closed'):
            raise ValueError('invalid_handoff_status')
        if not actor_id or not actor_id.strip():
            raise PermissionError('authenticated_principal_required')
        if after_id is not None and since_change_xid is None:
            raise ValueError('after_id_requires_since_change_xid')
        clean_after_id: str | None = None
        if after_id is not None:
            if not isinstance(after_id, str) or not after_id.strip():
                raise ValueError('invalid_after_id')
            clean_after_id = after_id.strip()
        clean_xid = self._parse_cursor_xid(since_change_xid) if since_change_xid is not None else None
        clauses = ['TRUE']
        params: list = []
        kind = self._lookup_principal_kind(actor_id)
        if kind != 'human':
            clauses.append("(recipient = %s OR recipient = 'all' OR sender_id = %s)")
            params.extend((actor_id, actor_id))
        if recipient is not None:
            clauses.append('recipient = %s')
            params.append(recipient.strip())
        if status is not None:
            clauses.append('status = %s')
            params.append(status)
        if ref_id is not None:
            clauses.append('ref_id = %s')
            params.append(ref_id.strip())
        if clean_xid is not None:
            clauses.append('change_xid < pg_snapshot_xmin(pg_current_snapshot())')
            if clean_after_id is not None:
                clauses.append('(change_xid, id) > (%s::text::xid8, %s)')
                params.extend((clean_xid, clean_after_id))
            else:
                clauses.append('change_xid > %s::text::xid8')
                params.append(clean_xid)
            order = 'change_xid ASC, id ASC'
        else:
            order = 'created_at DESC, id DESC'
        params.append(limit)
        rows = self._all(
            f"SELECT * FROM agent_handoffs WHERE {' AND '.join(clauses)} "
            f'ORDER BY {order} LIMIT %s',
            tuple(params),
        )
        for row in rows:
            if 'change_xid' in row and row['change_xid'] is not None:
                row['change_xid'] = str(row['change_xid'])
        return rows

    @atomic
    def reply_handoff(
        self,
        handoff_id: str,
        reply_text: str,
        *,
        status: str = 'replied',
        actor_id: str | None = None,
    ) -> dict:
        if not actor_id or not actor_id.strip():
            raise PermissionError('authenticated_principal_required')
        if status not in ('acked', 'replied', 'closed'):
            raise ValueError('invalid_handoff_status')
        clean_reply = reply_text.strip()
        reject_secret_text(('reply_text', clean_reply))
        row = self._get('agent_handoffs', handoff_id)
        kind = self._lookup_principal_kind(actor_id)
        if (
            kind != 'human'
            and row['sender_id'] != actor_id
            and row['recipient'] not in (actor_id, 'all')
        ):
            raise PermissionError('handoff_reply_forbidden')
        return self._one(
            'UPDATE agent_handoffs SET status = %s, reply_text = %s, replied_by = %s, '
            "updated_at = GREATEST(clock_timestamp(), updated_at + interval '1 microsecond') "
            'WHERE id = %s RETURNING *',
            (status, clean_reply, actor_id, handoff_id),
        )

    @atomic
    def handoff_count(
        self,
        *,
        recipient: str | None = None,
        actor_id: str | None = None,
    ) -> dict:
        """Return metadata-only handoff status counts for an authorized recipient."""
        if not actor_id or not actor_id.strip():
            raise PermissionError('authenticated_principal_required')
        self._lookup_principal_kind(actor_id)
        raw_target = actor_id if recipient is None else recipient
        canonical = validate_active_recipient(self._cur, raw_target)
        return fetch_handoff_counts(self._cur, canonical)

    @staticmethod
    def _parse_cursor_ts(raw: str) -> datetime:
        if not isinstance(raw, str) or not raw.strip():
            raise ValueError('invalid_since_updated_at')
        try:
            dt = datetime.fromisoformat(raw.strip())
        except ValueError:
            raise ValueError('invalid_since_updated_at') from None
        if dt.tzinfo is None:
            raise ValueError('invalid_since_updated_at')
        return dt

    @staticmethod
    def _parse_cursor_xid(raw: str) -> str:
        if not isinstance(raw, str) or not raw.strip().isdigit():
            raise ValueError('invalid_after_xid')
        val = int(raw.strip())
        if val < 0 or val > (1 << 64) - 1:
            raise ValueError('invalid_after_xid')
        return str(val)

    @atomic
    def list_handoff_changes(
        self,
        *,
        after_xid: str | None = None,
        since_updated_at: str | None = None,
        after_id: str | None = None,
        include_broadcasts: bool = True,
        exclude_self_actions: bool = False,
        limit: int = 50,
        actor_id: str | None = None,
    ) -> dict:
        """Return paginated handoff creations and updates ordered ascending by (change_xid, id)."""
        if type(limit) is not int or limit < 1 or limit > 200:
            raise ValueError('invalid_limit')
        if type(include_broadcasts) is not bool or type(exclude_self_actions) is not bool:
            raise ValueError('invalid_boolean_flag')
        if not actor_id or not actor_id.strip():
            raise PermissionError('authenticated_principal_required')
        if after_id is not None and after_xid is None:
            raise ValueError('after_id_requires_after_xid')
        clean_after_id: str | None = None
        if after_id is not None:
            if not isinstance(after_id, str) or not after_id.strip():
                raise ValueError('invalid_after_id')
            clean_after_id = after_id.strip()
        clean_xid = self._parse_cursor_xid(after_xid) if after_xid is not None else None
        since_dt = self._parse_cursor_ts(since_updated_at) if since_updated_at is not None else None

        clauses = ['change_xid < pg_snapshot_xmin(pg_current_snapshot())']
        params: list = []
        kind = self._lookup_principal_kind(actor_id)
        if kind != 'human':
            if include_broadcasts:
                clauses.append("(recipient = %s OR recipient = 'all' OR sender_id = %s)")
            else:
                clauses.append('(recipient = %s OR sender_id = %s)')
            params.extend((actor_id, actor_id))
        if not include_broadcasts:
            clauses.append("recipient <> 'all'")
        if exclude_self_actions:
            clauses.append('COALESCE(replied_by, sender_id) <> %s')
            params.append(actor_id)
        if since_dt is not None:
            clauses.append('updated_at > %s')
            params.append(since_dt)
        if clean_xid is not None and clean_after_id is not None:
            clauses.append('(change_xid, id) > (%s::text::xid8, %s)')
            params.extend((clean_xid, clean_after_id))
        elif clean_xid is not None:
            clauses.append('change_xid > %s::text::xid8')
            params.append(clean_xid)

        params.append(limit + 1)
        rows = self._all(
            f"SELECT * FROM agent_handoffs WHERE {' AND '.join(clauses)} "
            'ORDER BY change_xid ASC, id ASC LIMIT %s',
            tuple(params),
        )
        has_more = len(rows) > limit
        items = rows[:limit]
        for item in items:
            item['change_xid'] = str(item['change_xid'])
        if items:
            last = items[-1]
            next_cursor: dict | None = {'after_xid': last['change_xid'], 'after_id': last['id']}
        elif clean_xid is not None:
            next_cursor = {'after_xid': clean_xid, 'after_id': clean_after_id}
        else:
            next_cursor = None
        if next_cursor is not None and since_dt is not None:
            next_cursor['since_updated_at'] = since_dt.isoformat()
        return {'items': items, 'has_more': has_more, 'next_cursor': next_cursor}

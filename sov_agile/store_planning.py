"""Strictly non-dispatching, non-authorizing planning items with idempotency, versioning, and bounded search."""
import re

from psycopg.types.json import Jsonb

from .db import sha256_canonical
from .store_governance import atomic

PLANNING_KINDS = frozenset(('idea', 'plan', 'decision', 'roadmap'))
PLANNING_STATUSES = frozenset(('draft', 'active', 'superseded', 'rejected', 'archived'))
_IDEM_KEY_RE = re.compile(r'^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$')
_MAX_TITLE = 200
_MAX_BODY = 32000
_MAX_RATIONALE = 16000
_MAX_CHANGE_NOTE = 500
_MAX_REFS = 50
_MAX_REF_LEN = 160
_MAX_LIST_LIMIT = 100


def _clean_text(value: str, label: str, *, max_len: int, required: bool = True) -> str:
    if not isinstance(value, str):
        raise ValueError(f'invalid_{label}')  # noqa: TRY004
    cleaned = value.strip()
    if required and not cleaned:
        raise ValueError(f'invalid_{label}')
    if len(cleaned) > max_len:
        raise ValueError(f'{label}_too_long')
    return cleaned


def _clean_related_refs(raw: list | tuple) -> list[str]:
    if not isinstance(raw, (list, tuple)) or len(raw) > _MAX_REFS:
        raise ValueError('invalid_related_refs')
    cleaned: list[str] = []
    seen: set[str] = set()
    for item in raw:
        if not isinstance(item, str):
            raise ValueError('invalid_related_refs')  # noqa: TRY004
        val = item.strip()
        if not val or len(val) > _MAX_REF_LEN or any(ord(c) < 32 for c in val):
            raise ValueError('invalid_related_refs')
        if val not in seen:
            seen.add(val)
            cleaned.append(val)
    return cleaned


def _validate_kind(kind: str) -> str:
    if not isinstance(kind, str) or kind not in PLANNING_KINDS:
        raise ValueError('invalid_planning_kind')
    return kind


def _validate_status(status: str) -> str:
    if not isinstance(status, str) or status not in PLANNING_STATUSES:
        raise ValueError('invalid_planning_status')
    return status


def _validate_idempotency_key(key: str) -> str:
    if not isinstance(key, str) or not _IDEM_KEY_RE.fullmatch(key.strip()):
        raise ValueError('invalid_idempotency_key')
    return key.strip()


def _planning_content_sha256(row: dict) -> str:
    return sha256_canonical({
        'program_code': row['program_code'],
        'kind': row['kind'],
        'status': row['status'],
        'title': row['title'],
        'body': row['body'],
        'rationale': row['rationale'],
        'related_refs': list(row.get('related_refs') or []),
        'superseded_by': row.get('superseded_by'),
        'version': int(row['version']),
    })


def _strip_internal(row: dict) -> dict:
    return {k: v for k, v in row.items() if k != 'search_tsv'}


class PlanningStoreMixin:
    def _record_planning_revision(self, row: dict, actor_id: str, change_note: str) -> None:
        self._cur.execute(
            '''INSERT INTO planning_item_revisions
               (item_id, version, kind, status, title, body, rationale, related_refs,
                superseded_by, change_note, actor_id, content_sha256)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)''',
            (
                row['id'],
                row['version'],
                row['kind'],
                row['status'],
                row['title'],
                row['body'],
                row['rationale'],
                Jsonb(list(row.get('related_refs') or [])),
                row.get('superseded_by'),
                change_note,
                actor_id,
                _planning_content_sha256(row),
            ),
        )

    @atomic
    def create_planning_item(
        self,
        program_code: str,
        kind: str,
        title: str,
        body: str,
        idempotency_key: str,
        *,
        rationale: str = '',
        status: str = 'draft',
        related_refs: list = (),
        actor_id: str | None = None,
    ) -> dict:
        """Create a non-dispatching planning item idempotently; conflict on same key with different payload."""
        if not actor_id or not actor_id.strip():
            raise PermissionError('authenticated_principal_required')
        self._lookup_principal_kind(actor_id)
        prog = _clean_text(program_code, 'program_code', max_len=32)
        clean_kind = _validate_kind(kind)
        clean_status = _validate_status(status)
        if clean_status == 'superseded':
            raise ValueError('supersession_requires_target')
        clean_title = _clean_text(title, 'title', max_len=_MAX_TITLE)
        clean_body = _clean_text(body, 'body', max_len=_MAX_BODY)
        clean_rationale = _clean_text(rationale, 'rationale', max_len=_MAX_RATIONALE, required=False)
        clean_key = _validate_idempotency_key(idempotency_key)
        clean_refs = _clean_related_refs(related_refs)
        req_sha = sha256_canonical({
            'program_code': prog,
            'kind': clean_kind,
            'status': clean_status,
            'title': clean_title,
            'body': clean_body,
            'rationale': clean_rationale,
            'related_refs': clean_refs,
        })
        self._cur.execute(
            'SELECT pg_advisory_xact_lock(hashtext(%s), hashtext(%s))',
            (prog, clean_key),
        )
        existing = self._all(
            'SELECT * FROM planning_items WHERE program_code = %s AND idempotency_key = %s FOR UPDATE',
            (prog, clean_key),
        )
        if existing:
            if existing[0]['request_sha256'] != req_sha:
                raise ValueError('idempotency_conflict')
            return _strip_internal(existing[0])
        row = self._insert(
            'planning_items',
            program_code=prog,
            kind=clean_kind,
            status=clean_status,
            title=clean_title,
            body=clean_body,
            rationale=clean_rationale,
            related_refs=clean_refs,
            idempotency_key=clean_key,
            request_sha256=req_sha,
            created_by=actor_id,
            updated_by=actor_id,
        )
        self._record_planning_revision(row, actor_id, 'created')
        return _strip_internal(row)

    @atomic
    def get_planning_item(
        self,
        program_code: str,
        item_id: str,
        *,
        include_history: bool = False,
    ) -> dict:
        """Exact readback of a single planning item scoped strictly to program_code (opaque refs only)."""
        prog = _clean_text(program_code, 'program_code', max_len=32)
        iid = _clean_text(item_id, 'item_id', max_len=64)
        if type(include_history) is not bool:
            raise ValueError('invalid_include_history')
        row = _strip_internal(
            self._one(
                'SELECT * FROM planning_items WHERE id = %s AND program_code = %s',
                (iid, prog),
            )
        )
        if include_history:
            row['revisions'] = self._all(
                'SELECT * FROM planning_item_revisions WHERE item_id = %s AND version <= %s ORDER BY version ASC',
                (iid, int(row['version'])),
            )
        return row

    @atomic
    def list_planning_items(
        self,
        program_code: str,
        *,
        kind: str | None = None,
        status: str | None = None,
        search_text: str | None = None,
        limit: int = 50,
    ) -> list:
        """Bounded, strictly program-scoped listing and full-text search of planning items."""
        prog = _clean_text(program_code, 'program_code', max_len=32)
        if type(limit) is not int or limit < 1 or limit > _MAX_LIST_LIMIT:
            raise ValueError('invalid_limit')
        clauses = ['program_code = %s']
        params: list = [prog]
        if kind is not None:
            clauses.append('kind = %s')
            params.append(_validate_kind(kind))
        if status is not None:
            clauses.append('status = %s')
            params.append(_validate_status(status))
        if search_text is not None:
            q = _clean_text(search_text, 'search_text', max_len=200)
            clauses.append("search_tsv @@ plainto_tsquery('english', %s)")
            params.append(q)
        params.append(limit)
        rows = self._all(
            f"SELECT * FROM planning_items WHERE {' AND '.join(clauses)} "
            'ORDER BY updated_at DESC, id DESC LIMIT %s',
            tuple(params),
        )
        return [_strip_internal(r) for r in rows]

    def _assert_no_supersession_cycle(self, prog: str, source_id: str, target_id: str) -> None:
        visited = {source_id}
        cur_id: str | None = target_id
        first = True
        while cur_id is not None:
            rows = self._all(
                'SELECT id, superseded_by FROM planning_items WHERE id = %s AND program_code = %s FOR SHARE',
                (cur_id, prog),
            )
            if not rows:
                if first:
                    raise ValueError('invalid_supersession_target')
                break
            first = False
            nxt = rows[0].get('superseded_by')
            if nxt in visited:
                raise ValueError('invalid_supersession_cycle')
            visited.add(cur_id)
            cur_id = nxt

    def _apply_supersession_rules(
        self,
        updates: dict,
        *,
        superseded_by: str | None,
        current_status: str,
        current_superseded_by: str | None,
        prog: str,
        iid: str,
    ) -> None:
        if superseded_by is not None:
            target_id = _clean_text(superseded_by, 'superseded_by', max_len=64)
            if target_id == iid:
                raise ValueError('invalid_supersession_self')
            if 'status' in updates and updates['status'] != 'superseded':
                raise ValueError('supersession_requires_superseded_status')
            self._assert_no_supersession_cycle(prog, iid, target_id)
            updates['superseded_by'] = target_id
            updates['status'] = 'superseded'
            return
        eff_status = updates.get('status', current_status)
        if eff_status == 'superseded' and current_superseded_by is None:
            raise ValueError('supersession_requires_target')
        if eff_status != 'superseded' and current_superseded_by is not None:
            updates['superseded_by'] = None

    def _validate_planning_updates(
        self,
        *,
        title: str | None,
        body: str | None,
        rationale: str | None,
        status: str | None,
        related_refs: list | None,
        superseded_by: str | None,
        current_status: str,
        current_superseded_by: str | None,
        prog: str,
        iid: str,
    ) -> dict:
        updates: dict = {}
        if title is not None:
            updates['title'] = _clean_text(title, 'title', max_len=_MAX_TITLE)
        if body is not None:
            updates['body'] = _clean_text(body, 'body', max_len=_MAX_BODY)
        if rationale is not None:
            updates['rationale'] = _clean_text(rationale, 'rationale', max_len=_MAX_RATIONALE, required=False)
        if status is not None:
            updates['status'] = _validate_status(status)
        if related_refs is not None:
            updates['related_refs'] = _clean_related_refs(related_refs)
        self._apply_supersession_rules(
            updates,
            superseded_by=superseded_by,
            current_status=current_status,
            current_superseded_by=current_superseded_by,
            prog=prog,
            iid=iid,
        )
        if not updates:
            raise ValueError('no_planning_updates')
        return updates

    @atomic
    def update_planning_item(
        self,
        program_code: str,
        item_id: str,
        expected_version: int,
        *,
        title: str | None = None,
        body: str | None = None,
        rationale: str | None = None,
        status: str | None = None,
        related_refs: list | None = None,
        superseded_by: str | None = None,
        change_note: str = '',
        actor_id: str | None = None,
    ) -> dict:
        """Optimistically version-locked planning update preserving append-only revision history."""
        if not actor_id or not actor_id.strip():
            raise PermissionError('authenticated_principal_required')
        self._lookup_principal_kind(actor_id)
        prog = _clean_text(program_code, 'program_code', max_len=32)
        iid = _clean_text(item_id, 'item_id', max_len=64)
        if type(expected_version) is not int or expected_version < 1:
            raise ValueError('invalid_expected_version')
        note = _clean_text(change_note, 'change_note', max_len=_MAX_CHANGE_NOTE, required=False)
        if superseded_by is not None:
            self._cur.execute(
                "SELECT pg_advisory_xact_lock(hashtext('planning_sup'), hashtext(%s))",
                (prog,),
            )
        row = self._one(
            'SELECT * FROM planning_items WHERE id = %s AND program_code = %s FOR UPDATE',
            (iid, prog),
        )
        if int(row['version']) != expected_version:
            raise ValueError('version_conflict')
        updates = self._validate_planning_updates(
            title=title,
            body=body,
            rationale=rationale,
            status=status,
            related_refs=related_refs,
            superseded_by=superseded_by,
            current_status=row['status'],
            current_superseded_by=row.get('superseded_by'),
            prog=prog,
            iid=iid,
        )
        new_title = updates.get('title', row['title'])
        new_body = updates.get('body', row['body'])
        new_rationale = updates.get('rationale', row['rationale'])
        new_status = updates.get('status', row['status'])
        new_refs = updates.get('related_refs', list(row.get('related_refs') or []))
        new_sup = updates['superseded_by'] if 'superseded_by' in updates else row.get('superseded_by')
        updated = self._one(
            '''UPDATE planning_items
               SET title = %s, body = %s, rationale = %s, status = %s, related_refs = %s,
                   superseded_by = %s, version = version + 1, updated_by = %s,
                   updated_at = GREATEST(clock_timestamp(), updated_at + interval '1 microsecond')
               WHERE id = %s AND program_code = %s
               RETURNING *''',
            (new_title, new_body, new_rationale, new_status, Jsonb(new_refs), new_sup, actor_id, iid, prog),
        )
        self._record_planning_revision(updated, actor_id, note)
        return _strip_internal(updated)

"""Recipient alias resolution, active-recipient validation, secret guard, and counts."""
from __future__ import annotations

import re

RECIPIENT_ALIASES: dict[str, str] = {
    'prime': 'filmstudio_prime',
    'architect': 'sovworks_architect',
}
RECIPIENT_RE = re.compile(r'^[A-Za-z0-9][A-Za-z0-9._-]{1,63}$')

_SECRET_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ('private_key', re.compile(r'-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----')),
    ('github_token', re.compile(r'\b(?:gh[pousr]_[A-Za-z0-9_]{20,}|github_pat_[A-Za-z0-9_]{20,})\b')),
    ('api_key', re.compile(r'\b(?:sk-(?:ant-|proj-)?[A-Za-z0-9_-]{20,}|xai-[A-Za-z0-9_-]{20,}|AIza[0-9A-Za-z_-]{30,})\b')),
    ('jwt', re.compile(r'\beyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b')),
    ('bearer_token', re.compile(r'\bBearer\s+[A-Za-z0-9._~+/-]{20,}\b', re.IGNORECASE)),
    ('dsn_password', re.compile(r'\bpostgres(?:ql)?://[^\s:@/]+:[^\s@/]+@', re.IGNORECASE)),
)


class InboxPolicyError(ValueError):
    """ValueError carrying a safe, non-sensitive error message for clients."""

    def __init__(self, code: str, detail: str):
        super().__init__(detail)
        self.code = code
        self.detail = detail


def normalize_recipient(raw: str) -> str:
    """Trim and map well-known recipient aliases to canonical principal IDs."""
    if not isinstance(raw, str):
        raise ValueError('invalid_recipient')  # noqa: TRY004
    cleaned = raw.strip()
    if not cleaned:
        raise ValueError('invalid_recipient')
    return RECIPIENT_ALIASES.get(cleaned.lower(), cleaned)


def validate_active_recipient(cur, raw: str) -> str:
    """Resolve aliases and reject unknown/inactive recipients with scoped suggestions."""
    target = normalize_recipient(raw)
    if target == 'all':
        return target
    if not RECIPIENT_RE.fullmatch(target):
        raise InboxPolicyError('unknown_recipient', f'unknown_recipient: {raw.strip()!r}')
    cur.execute(
        'SELECT id FROM principals WHERE id = %s AND active = TRUE',
        (target,),
    )
    if cur.fetchone():
        return target
    cur.execute('SELECT id FROM principals WHERE active = TRUE ORDER BY id')
    active_ids = [row['id'] for row in cur.fetchall()]
    suggestions = ', '.join([*active_ids, 'all'])
    alias_hint = ', '.join(f'{k}->{v}' for k, v in sorted(RECIPIENT_ALIASES.items()))
    raise InboxPolicyError(
        'unknown_recipient',
        f'unknown_recipient: {raw.strip()!r}; valid: [{suggestions}]; aliases: [{alias_hint}]',
    )


def reject_secret_text(*fields: tuple[str, str]) -> None:
    """Refuse handoff text containing credential-like strings without echoing them."""
    for label, text in fields:
        if not text:
            continue
        for kind, pattern in _SECRET_PATTERNS:
            if pattern.search(text):
                raise InboxPolicyError(
                    'secret_detected',
                    f'secret_detected in {label} ({kind})',
                )


def fetch_handoff_counts(cur, recipient: str) -> dict:
    """Return metadata-only handoff status counts for one canonical recipient."""
    cur.execute(
        "SELECT "
        "COUNT(*) FILTER (WHERE status = 'open') AS open, "
        "COUNT(*) FILTER (WHERE status = 'acked') AS acked, "
        "COUNT(*) FILTER (WHERE status = 'replied') AS replied, "
        "COUNT(*) FILTER (WHERE status = 'closed') AS closed "
        'FROM agent_handoffs WHERE recipient = %s',
        (recipient,),
    )
    row = cur.fetchone() or {}
    open_count = int(row.get('open', 0) or 0)
    return {
        'recipient': recipient,
        'open': open_count,
        'acked': int(row.get('acked', 0) or 0),
        'replied': int(row.get('replied', 0) or 0),
        'closed': int(row.get('closed', 0) or 0),
        'unread': open_count,
    }


def validate_count_recipients(raw, *, required: bool) -> frozenset[str] | None:
    """Validate optional per-token count_recipients allowlist."""
    if raw is None:
        if required:
            raise ValueError('inbox_count_only_requires_count_recipients')
        return None
    if not isinstance(raw, (list, tuple)) or not raw:
        raise ValueError('invalid_count_recipients')
    out: set[str] = set()
    for item in raw:
        if not isinstance(item, str):
            raise ValueError('invalid_count_recipients')  # noqa: TRY004
        norm = normalize_recipient(item)
        if norm != 'all' and not RECIPIENT_RE.fullmatch(norm):
            raise ValueError('invalid_count_recipients')
        out.add(norm)
    return frozenset(out)

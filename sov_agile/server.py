"""Authenticated HTTP action endpoint and MCP-compatible tool catalog."""
import json
import math
import re
import threading
from datetime import date, datetime
from decimal import Decimal
from hmac import compare_digest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from inspect import Parameter, signature
from ipaddress import ip_address
from socket import SOCK_STREAM, getaddrinfo
from types import UnionType
from typing import get_args
from urllib.parse import urlsplit
from uuid import UUID

from psycopg import IntegrityError

from . import __version__
from .inbox_policy import (
    InboxPolicyError,
    normalize_recipient,
    validate_count_recipients,
)
from .inbox_stream import handle_inbox_stream
from .mcp_http import handle_mcp_http, jsonrpc_error, v1_tools_for_scope
from .store import PRIVACY_RANK, AgileStore

# Findings addressed: shared HTTP/MCP scope enforcement and caller-bound memory.
# Direct dispatch remains a trusted in-process interface.
MAX_BODY = 2 * 1024 * 1024
_PAYLOAD_REJECTED = object()
OPERATIONS = (
    'upsert_program', 'list_programs',
    'create_vision', 'revise_vision', 'list_visions', 'create_mvp', 'list_mvps',
    'create_story', 'update_story', 'transition_story', 'rank_stories',
    'story_history', 'query_backlog', 'lint_story', 'plan_sprint', 'list_sprints',
    'list_sprint_stories', 'start_sprint', 'pause_sprint', 'resume_sprint', 'close_sprint',
    'record_evidence', 'record_delivery', 'record_decision', 'sign_approval',
    'artifact_content_sha256', 'request_review', 'claim_review', 'record_review_verdict',
    'record_review_merge', 'record_observation', 'propose_feedback_story',
    'po_remember', 'po_recall',
    'post_handoff', 'list_handoffs', 'list_handoff_changes', 'reply_handoff', 'handoff_count',
    'create_planning_item', 'get_planning_item', 'list_planning_items', 'update_planning_item',
)
INBOX_OPS = frozenset((
    'list_handoffs', 'list_handoff_changes', 'post_handoff', 'reply_handoff',
))
PLANNING_OPS = frozenset((
    'create_planning_item', 'get_planning_item', 'list_planning_items', 'update_planning_item',
))
_PROGRAM_CODE_RE = re.compile(r'^[A-Z0-9][A-Z0-9_-]{1,31}$')
READ_OPS = frozenset((
    'list_programs', 'list_visions', 'list_mvps', 'list_sprints', 'list_sprint_stories',
    'story_history', 'query_backlog', 'lint_story', 'artifact_content_sha256', 'po_recall',
    'list_handoffs', 'list_handoff_changes', 'handoff_count',
))
SCOPE_OPS = {
    'inbox_count_only': frozenset(('handoff_count',)),
    'inbox_only': INBOX_OPS,
    'architect_planner': INBOX_OPS | PLANNING_OPS,
    'reader': READ_OPS,
    'factory': READ_OPS | frozenset((
        'transition_story', 'pause_sprint', 'record_evidence', 'record_delivery', 'request_review',
        'claim_review', 'record_review_verdict', 'record_review_merge',
        'record_observation', 'propose_feedback_story', 'post_handoff', 'reply_handoff',
    )),
    'po': READ_OPS | frozenset((
        'upsert_program', 'create_vision', 'revise_vision', 'create_mvp',
        'create_story', 'update_story', 'rank_stories', 'plan_sprint',
        'pause_sprint', 'close_sprint', 'record_decision',
        'propose_feedback_story', 'po_remember', 'po_recall', 'post_handoff', 'reply_handoff',
    )),
    'human': frozenset(OPERATIONS),
    'admin': frozenset(OPERATIONS) - {'sign_approval'},
}
ALLOWED_SCOPES_BY_KIND = {
    'human': frozenset(('human', 'admin', 'po', 'factory', 'reader', 'inbox_only', 'inbox_count_only', 'architect_planner')),
    'service': frozenset(('admin', 'factory', 'reader', 'inbox_only', 'inbox_count_only')),
    'po': frozenset(('po', 'reader', 'inbox_only', 'inbox_count_only', 'architect_planner')),
    'agent': frozenset(('factory', 'reader', 'inbox_only', 'inbox_count_only', 'architect_planner')),
}
IDENTITY_FIELDS = (
    'authored_by', 'actor_id', 'recorded_by', 'delivered_by',
    'decided_by', 'signer_id', 'reviewer_id', 'author_id', 'sender_id',
)
JSON_TYPES = {str: 'string', bool: 'boolean', int: 'integer', dict: 'object', list: 'array'}


def _base_type(annotation):
    if isinstance(annotation, UnionType):
        non_none = [t for t in get_args(annotation) if t is not type(None)]
        if len(non_none) == 1:
            return non_none[0]
    return annotation


def _parameters(op):
    return {name: parameter for name, parameter in signature(
        getattr(AgileStore, op)).parameters.items() if name != 'self'}


ARRAY_ITEM_SCHEMAS = {
    'ordered_story_ids': {'type': 'string'},
    'story_ids': {'type': 'string'},
    'evidence_ids': {'type': 'string'},
    'labels': {'type': 'string'},
    'related_refs': {'type': 'string'},
    'findings': {'type': 'string'},
}


def tool_catalog() -> list:
    tools = []
    for op in OPERATIONS:
        properties, required = {}, []
        auto_bound = set(IDENTITY_FIELDS)
        if op in ('po_remember', 'po_recall'):
            auto_bound.add('po_principal_id')
        for name, parameter in _parameters(op).items():
            kind = JSON_TYPES[_base_type(parameter.annotation)]
            is_auto = name in auto_bound
            field = {'type': [kind, 'null'] if (parameter.default is None or is_auto) else kind}
            if kind == 'array':
                field['items'] = dict(ARRAY_ITEM_SCHEMAS.get(name, {'type': 'string'}))
            if parameter.default is Parameter.empty and not is_auto:
                required.append(name)
            elif parameter.default is not Parameter.empty:
                field['default'] = parameter.default
            properties[name] = field
        tools.append({'name': op, 'description': op.replace('_', ' '), 'inputSchema': {
            'type': 'object', 'properties': properties, 'required': required,
            'additionalProperties': False,
        }})
    return tools


def _validate_args(op, args):
    if not isinstance(op, str) or op not in OPERATIONS:
        raise ValueError('unknown_operation')
    if not isinstance(args, dict):
        raise ValueError('args_must_be_object')  # noqa: TRY004
    parameters = _parameters(op)
    if any(name not in parameters for name in args):
        raise ValueError('unexpected_argument')
    for name, parameter in parameters.items():
        if name not in args:
            if parameter.default is Parameter.empty:
                raise ValueError('missing_argument')
            continue
        value = args[name]
        if value is None and parameter.default is None:
            continue
        expected = _base_type(parameter.annotation)
        valid = isinstance(value, (list, tuple)) if expected is list else type(value) is expected
        if not valid:
            raise ValueError('invalid_argument_type')
        if (
            name in ('ordered_story_ids', 'story_ids', 'evidence_ids', 'labels', 'related_refs')
            and any(not isinstance(item, str) for item in value)
        ):
            raise ValueError('invalid_array_item')


def _jsonable(value):
    if isinstance(value, dict):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_jsonable(item) for item in value]
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, (Decimal, UUID)):
        return str(value)
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError('non_finite_number')
    return value


def dispatch_op(store: AgileStore, op: str, args: dict) -> dict:
    """Dispatch a trusted action and return a JSON-compatible result envelope."""
    _validate_args(op, args)
    try:
        result = getattr(store, op)(**args)
    except IntegrityError:
        raise ValueError('constraint_violation') from None
    return {'schema_version': 1, 'ok': True, 'result': _jsonable(result)}


def _validate_allowed_programs(raw, *, required: bool) -> frozenset[str] | None:
    if raw is None:
        if required:
            raise ValueError('planner_requires_explicit_allowed_programs')
        return None
    if not isinstance(raw, (list, tuple)) or not raw:
        raise ValueError('invalid_allowed_programs')
    out: set[str] = set()
    for item in raw:
        if not isinstance(item, str) or not _PROGRAM_CODE_RE.fullmatch(item):
            raise ValueError('invalid_allowed_programs')
        out.add(item)
    return frozenset(out)


def validate_tokens(tokens):
    if not isinstance(tokens, dict):
        raise ValueError('invalid_tokens')  # noqa: TRY004
    credentials = []
    for secret, entry in tokens.items():
        if not isinstance(secret, str) or not secret.strip():
            raise ValueError('invalid_tokens')
        allowed_programs: frozenset[str] | None = None
        count_recipients: frozenset[str] | None = None
        if isinstance(entry, str):
            principal, scope = entry, None
        elif (
            isinstance(entry, dict)
            and {'principal', 'scope'} <= set(entry) <= {'principal', 'scope', 'allowed_programs', 'count_recipients'}
        ):
            principal, scope = entry['principal'], entry['scope']
            if not isinstance(scope, str) or scope not in SCOPE_OPS:
                raise ValueError('invalid_tokens')
            allowed_programs = _validate_allowed_programs(
                entry.get('allowed_programs'),
                required=(scope == 'architect_planner'),
            )
            count_recipients = validate_count_recipients(
                entry.get('count_recipients'),
                required=(scope == 'inbox_count_only'),
            )
        else:
            raise ValueError('invalid_tokens')
        if not isinstance(principal, str) or not principal.strip():
            raise ValueError('invalid_tokens')
        ident = (
            (principal, scope, allowed_programs, count_recipients)
            if count_recipients is not None
            else (principal, scope, allowed_programs)
        )
        credentials.append((secret.encode('utf-8'), ident))
    return tuple(credentials)


def match_token(candidate, credentials):
    if not isinstance(candidate, str) or not candidate.strip():
        raise PermissionError('invalid_token')
    supplied, matched = candidate.encode('utf-8'), None
    for secret, identity in credentials:
        if compare_digest(supplied, secret):
            matched = identity
    if matched is None:
        raise PermissionError('invalid_token')
    return matched


def resolve_identity(store, identity):
    principal_id, scope = identity[0], identity[1]
    kind = store._principal_kind(principal_id)
    if scope is None:
        scope = {'human': 'human', 'po': 'po', 'agent': 'factory',
                 'service': 'factory'}.get(kind, 'reader')
    elif scope not in ALLOWED_SCOPES_BY_KIND.get(kind, frozenset(('reader',))):
        raise PermissionError('scope_kind_mismatch')
    return principal_id, scope


def _enforce_scope(op, scope):
    if not isinstance(op, str) or op not in OPERATIONS:
        raise ValueError('unknown_operation')
    if not isinstance(scope, str) or scope not in SCOPE_OPS or op not in SCOPE_OPS[scope]:
        raise PermissionError('insufficient_scope')


def _bind_identity(op, args, principal_id, scope='reader'):
    if not isinstance(principal_id, str) or not principal_id.strip():
        raise PermissionError('authenticated_principal_required')
    fields = IDENTITY_FIELDS
    if op in ('po_remember', 'po_recall'):
        fields += ('po_principal_id',)
    parameters = _parameters(op)
    for name in fields:
        if name in parameters:
            if args.get(name) not in (None, principal_id):
                raise PermissionError('principal_identity_mismatch')
            args[name] = principal_id


def _enforce_program_allowlist(op, bound, *, scope, allowed_programs):
    if scope == 'architect_planner' and not allowed_programs:
        raise PermissionError('planner_program_allowlist_required')
    if allowed_programs is None or op in INBOX_OPS:
        return
    prog = bound.get('program_code')
    if not isinstance(prog, str) or prog not in allowed_programs:
        raise PermissionError('program_not_allowed')


def dispatch_authenticated(
    store, op, args, *, principal_id, scope, allowed_programs=None, count_recipients=None,
):
    if op == 'sign_approval' and scope != 'human':
        raise PermissionError('human_scope_required')
    _enforce_scope(op, scope)
    if not isinstance(args, dict):
        raise ValueError('args_must_be_object')  # noqa: TRY004
    bound = dict(args)
    _bind_identity(op, bound, principal_id, scope)
    _enforce_program_allowlist(op, bound, scope=scope, allowed_programs=allowed_programs)
    if op == 'handoff_count':
        raw_rec = bound.get('recipient')
        if raw_rec is None and scope == 'inbox_count_only':
            raise PermissionError('count_recipient_required')
        target = principal_id if raw_rec is None else normalize_recipient(raw_rec)
        if scope != 'human' and target != principal_id:
            if not count_recipients or target not in count_recipients:
                raise PermissionError('count_recipient_forbidden')
        bound['recipient'] = target
    if op == 'po_recall':
        ceiling = store._principal_privacy_ceiling(principal_id)
        requested = bound.get('max_privacy_tier')
        if requested is None:
            bound['max_privacy_tier'] = ceiling
        elif not isinstance(requested, str) or requested not in PRIVACY_RANK:
            raise ValueError('invalid_privacy_tier')
        elif PRIVACY_RANK[requested] > PRIVACY_RANK[ceiling]:
            raise PermissionError('privacy_tier_not_allowed')
    return dispatch_op(store, op, bound)


def _bind_address(host, port, allow_non_loopback, tokens):
    addresses = getaddrinfo(host, port, type=SOCK_STREAM)
    if not addresses:
        raise ValueError('host_resolution_failed')
    if (
        any(not ip_address(address[4][0]).is_loopback for address in addresses)
        and (not allow_non_loopback or not tokens)
    ):
        raise ValueError('non_loopback_requires_opt_in_and_tokens')
    family, _, _, _, sockaddr = addresses[0]
    return family, sockaddr


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate_json_key')
        result[key] = value
    return result


def _reject_constant(value):
    raise ValueError('non_finite_number')


def _envelope(payload):
    if not isinstance(payload, dict):
        raise ValueError('envelope_must_be_object')  # noqa: TRY004
    if set(payload) - {'schema_version', 'op', 'args', 'correlation_id'}:
        raise ValueError('unexpected_envelope_field')
    if type(payload.get('schema_version')) is not int or payload['schema_version'] != 1:
        raise ValueError('unsupported_schema_version')
    op, args = payload['op'], payload['args']
    if not isinstance(op, str) or op not in OPERATIONS:
        raise ValueError('unknown_operation')
    if not isinstance(args, dict):
        raise ValueError('args_must_be_object')  # noqa: TRY004
    correlation = payload.get('correlation_id')
    if correlation is not None and not isinstance(correlation, str):
        raise ValueError('invalid_correlation_id')
    args = dict(args)
    if correlation is not None and 'correlation_id' in _parameters(op):
        if args.get('correlation_id') not in (None, correlation):
            raise ValueError('correlation_id_mismatch')
        args['correlation_id'] = correlation
    return op, args, correlation


def create_server(store: AgileStore, tokens: dict, host='127.0.0.1', port=0,
                  *, allow_non_loopback=False, allow_unauthenticated=False) -> ThreadingHTTPServer:
    """Create an unstarted server with validated principal and scope mappings."""
    if allow_unauthenticated and allow_non_loopback:
        raise ValueError('unauthenticated_non_loopback_forbidden')
    credentials = validate_tokens(tokens)
    if not credentials and not allow_unauthenticated:
        raise ValueError('tokens_required')
    family, address = _bind_address(host, port, allow_non_loopback, credentials)

    class Handler(BaseHTTPRequestHandler):
        timeout = 5.0
        server_version = 'sov-agile'
        sys_version = ''

        def log_message(self, format, *args):
            pass

        def _send(self, status, payload):
            data = json.dumps(payload, ensure_ascii=False, allow_nan=False).encode('utf-8')
            self.send_response(status)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(data)))
            self.send_header('Cache-Control', 'no-store')
            self.send_header('Connection', 'close')
            if status == 401:
                self.send_header('WWW-Authenticate', 'Bearer')
            self.end_headers()
            self.close_connection = True
            self.wfile.write(data)

        def _authenticate(self):
            self.principal_id, self.scope = None, 'reader'
            self.allowed_programs, self.count_recipients = None, None
            if not credentials and allow_unauthenticated:
                return True
            headers = self.headers.get_all('Authorization', [])
            scheme, separator, candidate = headers[0].partition(' ') if len(headers) == 1 else ('', '', '')
            try:
                identity = match_token(candidate, credentials)
                if scheme.lower() != 'bearer' or not separator:
                    raise PermissionError('invalid_token')
                self.principal_id, self.scope = resolve_identity(store, identity)
                self.allowed_programs = identity[2] if len(identity) > 2 else None
                self.count_recipients = identity[3] if len(identity) > 3 else None
            except (PermissionError, ValueError, LookupError):
                self._send(401, {'ok': False, 'error': 'unauthorized'})
                return False
            except Exception:  # noqa: BLE001
                self._send(500, {'ok': False, 'error': 'internal_error'})
                return False
            return True

        def _read_payload(self):
            if self.headers.get_all('Transfer-Encoding'):
                raise ValueError('transfer_encoding_not_supported')
            lengths = self.headers.get_all('Content-Length', [])
            if len(lengths) != 1 or not lengths[0].isascii() or not lengths[0].isdigit():
                raise ValueError('invalid_content_length')
            if len(lengths[0]) > 10 or int(lengths[0]) > MAX_BODY:
                self._send(413, {'ok': False, 'error': 'body_too_large'})
                return _PAYLOAD_REJECTED
            size = int(lengths[0])
            raw = self.rfile.read(size)
            if len(raw) != size:
                raise ValueError('incomplete_body')
            return json.loads(raw.decode('utf-8'), object_pairs_hook=_unique_object,
                              parse_constant=_reject_constant)

        def _send_empty(self, status, *, allow=None):
            self.send_response(status)
            self.send_header('Content-Length', '0')
            self.send_header('Cache-Control', 'no-store')
            self.send_header('Connection', 'close')
            if allow:
                self.send_header('Allow', allow)
            self.end_headers()
            self.close_connection = True

        def do_GET(self):
            if self.path == '/health':
                self._send(200, {'ok': True, 'service': 'sov-agile', 'version': __version__})
                return
            if not self._authenticate():
                return
            if self.path == '/v1/tools':
                self._send(200, {'schema_version': 1, 'tools': v1_tools_for_scope(self.scope, authenticated=self.principal_id is not None)})
            elif urlsplit(self.path).path == '/v1/inbox/stream':
                handle_inbox_stream(
                    self, store,
                    principal_id=self.principal_id, scope=self.scope,
                    scope_ops=SCOPE_OPS, jsonable=_jsonable,
                    stop_event=self.server.stop_event,
                )
            elif self.path == '/mcp':
                self._send_empty(405, allow='POST')
            else:
                self._send(404, {'ok': False, 'error': 'not_found'})

        def do_DELETE(self):
            if not self._authenticate():
                return
            if self.path == '/mcp':
                self._send_empty(405, allow='POST')
            else:
                self._send(404, {'ok': False, 'error': 'not_found'})

        def _handle_mcp(self):
            try:
                payload = self._read_payload()
            except (ValueError, UnicodeDecodeError):
                self._send(400, jsonrpc_error(None, -32700, 'Parse error'))
                return
            if payload is _PAYLOAD_REJECTED:
                return
            status, response = handle_mcp_http(
                store, payload, principal_id=self.principal_id, scope=self.scope,
                allowed_programs=self.allowed_programs,
                count_recipients=self.count_recipients)
            if response is None:
                self._send_empty(status)
            else:
                self._send(status, response)

        def do_POST(self):
            correlation = None
            try:
                if not self._authenticate():
                    return
                if self.path == '/mcp':
                    self._handle_mcp()
                    return
                if self.path != '/v1/rpc':
                    self._send(404, {'ok': False, 'error': 'not_found'})
                    return
                payload = self._read_payload()
                if payload is _PAYLOAD_REJECTED:
                    return
                op, args, correlation = _envelope(payload)
                if self.principal_id is None:
                    _enforce_scope(op, 'reader')
                    if op in ('po_recall', 'list_handoffs', 'list_handoff_changes', 'handoff_count'):
                        raise PermissionError('authenticated_principal_required')
                    result = dispatch_op(store, op, args)
                else:
                    result = dispatch_authenticated(
                        store, op, args,
                        principal_id=self.principal_id, scope=self.scope,
                        allowed_programs=self.allowed_programs,
                        count_recipients=self.count_recipients)
                result['correlation_id'] = correlation
                self._send(200, result)
            except (BrokenPipeError, ConnectionResetError):
                self.close_connection = True
            except TimeoutError:
                self._send(408, {'ok': False, 'error': 'request_timeout'})
            except PermissionError:
                self._send(403, {'ok': False, 'error': 'forbidden', 'correlation_id': correlation})
            except InboxPolicyError as exc:
                self._send(400, {'ok': False, 'error': exc.code, 'detail': exc.detail, 'correlation_id': correlation})
            except (ValueError, KeyError):
                self._send(400, {'ok': False, 'error': 'invalid_request', 'correlation_id': correlation})
            except LookupError:
                self._send(404, {'ok': False, 'error': 'not_found', 'correlation_id': correlation})
            except Exception:  # noqa: BLE001
                self._send(500, {'ok': False, 'error': 'internal_error', 'correlation_id': correlation})

    class Server(ThreadingHTTPServer):
        address_family = family
        daemon_threads = True

        def __init__(self, *args, **kwargs):
            self.stop_event = threading.Event()
            super().__init__(*args, **kwargs)

        def shutdown(self):
            self.stop_event.set()
            super().shutdown()

        def handle_error(self, request, client_address):
            pass

    return Server(address, Handler)

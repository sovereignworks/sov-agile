"""Role-scoped Streamable HTTP MCP JSON-RPC 2.0 handler (tools + prompts + skill resources)."""
from __future__ import annotations

import json
import os
from pathlib import Path

from . import __version__

SUPPORTED_PROTOCOL_VERSIONS = ('2025-06-18', '2025-03-26', '2024-11-05')
DEFAULT_PROTOCOL_VERSION = '2025-03-26'
DEFAULT_SKILLS_DIR = '/opt/sovworks/sov-qa/current/skills'

SKILL_CATALOG = {
    'vision': 'Negotiate and lock a clear product vision with the human PO',
    'backlog': 'Generate a top-to-bottom product backlog with behavioral oracles from an approved vision',
    'architecture': 'Negotiate product architecture, boundaries, and technical decisions with the human',
    'decompose': 'Break approved backlog & architecture into SpecKit-lite specs and lint-clean stories',
    'spec_audit': 'Audit cross-spec consistency and propose 2-3 initial sprints',
    'sprint_review': 'Evaluate completed sprint deliveries & Lunduke findings and propose next 1-3 sprints',
    'author': 'Implement a single approved story inside a writable bwrap workspace with real tests',
    'review': 'Non-poisoning cross-family correctness PR review on a read-only checkout',
    'oracle': 'Explore live deployed app as a real user, freeze deterministic QA plans, file real defects',
    'council': 'Code-grounded multi-family design & architecture review on read-only checkouts',
    'security_scan': 'Separate bounded security audit requiring reproducible PoCs',
}

SCOPE_SKILLS = {
    'inbox_count_only': frozenset(),
    'inbox_only': frozenset(),
    'architect_planner': frozenset(),
    'reader': frozenset(('review', 'council', 'oracle', 'security_scan')),
    'factory': frozenset(('author', 'review', 'oracle')),
    'po': frozenset(SKILL_CATALOG.keys()),
    'human': frozenset(SKILL_CATALOG.keys()),
    'admin': frozenset(SKILL_CATALOG.keys()),
}


def jsonrpc_error(identifier, code: int, message: str) -> dict:
    return {'jsonrpc': '2.0', 'id': identifier, 'error': {'code': code, 'message': message}}


def _tool_result(payload, *, is_error: bool = False) -> dict:
    text = payload if isinstance(payload, str) else json.dumps(
        payload, ensure_ascii=False, allow_nan=False)
    return {'content': [{'type': 'text', 'text': text}], 'isError': is_error}


def _skills_dir() -> Path:
    return Path(os.environ.get('SOV_AGILE_SKILLS_DIR', DEFAULT_SKILLS_DIR))


def _read_skill(name: str) -> str:
    if name not in SKILL_CATALOG:
        raise LookupError('unknown_skill')
    path = _skills_dir() / f'{name}.md'
    if path.is_file():
        return path.read_text(encoding='utf-8')
    return f'# SovWorks Skill: {name}\n\n{SKILL_CATALOG[name]}\n'


def scoped_skills(scope: str) -> list[dict]:
    allowed = SCOPE_SKILLS.get(scope, frozenset())
    return [
        {'name': name, 'description': desc, 'uri': f'sovworks://skills/{name}.md'}
        for name, desc in SKILL_CATALOG.items()
        if name in allowed
    ]


def scoped_tool_catalog(scope: str, *, authenticated: bool = True) -> list:
    from . import server

    allowed = set(server.SCOPE_OPS.get(scope, frozenset()))
    if not authenticated:
        allowed.discard('po_recall')
        allowed.discard('list_handoffs')
        allowed.discard('list_handoff_changes')
        allowed.discard('handoff_count')
    return [tool for tool in server.tool_catalog() if tool['name'] in allowed]


def v1_tools_for_scope(scope: str, *, authenticated: bool = True) -> list:
    from . import server

    if not authenticated or scope in ('architect_planner', 'inbox_only', 'inbox_count_only', 'reader'):
        return scoped_tool_catalog(scope, authenticated=authenticated)
    if scope in ('admin', 'human'):
        return server.tool_catalog()
    return [tool for tool in server.tool_catalog() if tool['name'] not in server.PLANNING_OPS]


def handle_mcp_http(
    store, payload, *, principal_id, scope: str, allowed_programs=None, count_recipients=None,
) -> tuple[int, dict | None]:
    """Handle one decoded JSON-RPC 2.0 MCP message over HTTP.

    Returns (http_status, response_dict_or_None). Notifications return (202, None).
    Authorization failures return HTTP 403 with a JSON-RPC error payload.
    """
    from . import server

    if not isinstance(payload, dict):
        return 400, jsonrpc_error(None, -32600, 'Invalid Request')
    identifier = payload.get('id')
    valid_id = identifier is None or type(identifier) in (str, int)
    method = payload.get('method')
    if payload.get('jsonrpc') != '2.0' or not isinstance(method, str) or not valid_id:
        return 400, jsonrpc_error(None, -32600, 'Invalid Request')
    notification = 'id' not in payload
    params = payload.get('params', {})
    if params is None:
        params = {}
    if not isinstance(params, dict):
        return (202, None) if notification else (400, jsonrpc_error(identifier, -32602, 'Invalid params'))
    if notification:
        return 202, None

    effective_scope = 'reader' if principal_id is None else scope
    if method == 'initialize':
        requested = params.get('protocolVersion')
        proto = requested if requested in SUPPORTED_PROTOCOL_VERSIONS else DEFAULT_PROTOCOL_VERSION
        return 200, {
            'jsonrpc': '2.0',
            'id': identifier,
            'result': {
                'protocolVersion': proto,
                'capabilities': {
                    'tools': {'listChanged': False},
                    'prompts': {'listChanged': False},
                    'resources': {'listChanged': False, 'subscribe': False},
                },
                'serverInfo': {'name': 'sov-agile', 'version': __version__},
            },
        }
    if method == 'ping':
        return 200, {'jsonrpc': '2.0', 'id': identifier, 'result': {}}
    if method == 'tools/list':
        tools = scoped_tool_catalog(effective_scope, authenticated=principal_id is not None)
        return 200, {'jsonrpc': '2.0', 'id': identifier, 'result': {'tools': tools}}
    if method == 'prompts/list':
        prompts = [{'name': s['name'], 'description': s['description']} for s in scoped_skills(effective_scope)]
        return 200, {'jsonrpc': '2.0', 'id': identifier, 'result': {'prompts': prompts}}
    if method == 'prompts/get':
        name = params.get('name')
        if not isinstance(name, str) or name not in SKILL_CATALOG:
            return 200, jsonrpc_error(identifier, -32602, 'unknown_prompt')
        if name not in SCOPE_SKILLS.get(effective_scope, frozenset()):
            return 403, jsonrpc_error(identifier, -32003, 'forbidden')
        text = _read_skill(name)
        return 200, {
            'jsonrpc': '2.0',
            'id': identifier,
            'result': {
                'description': SKILL_CATALOG[name],
                'messages': [{'role': 'user', 'content': {'type': 'text', 'text': text}}],
            },
        }
    if method == 'resources/list':
        resources = [
            {'uri': s['uri'], 'name': s['name'], 'description': s['description'], 'mimeType': 'text/markdown'}
            for s in scoped_skills(effective_scope)
        ]
        return 200, {'jsonrpc': '2.0', 'id': identifier, 'result': {'resources': resources}}
    if method == 'resources/read':
        uri = params.get('uri')
        if not isinstance(uri, str) or not uri.startswith('sovworks://skills/') or not uri.endswith('.md'):
            return 200, jsonrpc_error(identifier, -32602, 'unknown_resource')
        name = uri[len('sovworks://skills/'):-len('.md')]
        if name not in SKILL_CATALOG:
            return 200, jsonrpc_error(identifier, -32602, 'unknown_resource')
        if name not in SCOPE_SKILLS.get(effective_scope, frozenset()):
            return 403, jsonrpc_error(identifier, -32003, 'forbidden')
        return 200, {
            'jsonrpc': '2.0',
            'id': identifier,
            'result': {'contents': [{'uri': uri, 'mimeType': 'text/markdown', 'text': _read_skill(name)}]},
        }
    if method == 'tools/call':
        op = params.get('name')
        args = params.get('arguments', {})
        if args is None:
            args = {}
        if not isinstance(op, str) or not isinstance(args, dict):
            return 400, jsonrpc_error(identifier, -32602, 'Invalid params')
        try:
            if principal_id is None:
                server._enforce_scope(op, 'reader')
                if op in ('po_recall', 'list_handoffs', 'list_handoff_changes', 'handoff_count'):
                    raise PermissionError('authenticated_principal_required')
                result = server.dispatch_op(store, op, args)
            else:
                result = server.dispatch_authenticated(
                    store, op, args, principal_id=principal_id, scope=scope,
                    allowed_programs=allowed_programs, count_recipients=count_recipients)
        except PermissionError:
            return 403, jsonrpc_error(identifier, -32003, 'forbidden')
        except server.InboxPolicyError as exc:
            return 200, {'jsonrpc': '2.0', 'id': identifier,
                         'result': _tool_result(exc.detail, is_error=True)}
        except (ValueError, KeyError):
            return 200, {'jsonrpc': '2.0', 'id': identifier,
                         'result': _tool_result('invalid_request', is_error=True)}
        except LookupError:
            return 200, {'jsonrpc': '2.0', 'id': identifier,
                         'result': _tool_result('not_found', is_error=True)}
        return 200, {'jsonrpc': '2.0', 'id': identifier,
                     'result': _tool_result(result, is_error=False)}
    return 200, jsonrpc_error(identifier, -32601, 'Method not found')

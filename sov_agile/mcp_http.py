"""Role-scoped Streamable HTTP MCP JSON-RPC 2.0 handler for sov-agile."""
import json

from . import __version__

SUPPORTED_PROTOCOL_VERSIONS = ('2025-06-18', '2025-03-26', '2024-11-05')
DEFAULT_PROTOCOL_VERSION = '2025-03-26'


def jsonrpc_error(identifier, code: int, message: str) -> dict:
    return {'jsonrpc': '2.0', 'id': identifier, 'error': {'code': code, 'message': message}}


def _tool_result(payload, *, is_error: bool = False) -> dict:
    text = payload if isinstance(payload, str) else json.dumps(
        payload, ensure_ascii=False, allow_nan=False)
    return {'content': [{'type': 'text', 'text': text}], 'isError': is_error}


def scoped_tool_catalog(scope: str, *, authenticated: bool = True) -> list:
    from . import server

    allowed = set(server.SCOPE_OPS.get(scope, frozenset()))
    if not authenticated:
        allowed.discard('po_recall')
    return [tool for tool in server.tool_catalog() if tool['name'] in allowed]


def handle_mcp_http(store, payload, *, principal_id, scope: str) -> tuple[int, dict | None]:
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

    if method == 'initialize':
        requested = params.get('protocolVersion')
        proto = requested if requested in SUPPORTED_PROTOCOL_VERSIONS else DEFAULT_PROTOCOL_VERSION
        return 200, {
            'jsonrpc': '2.0',
            'id': identifier,
            'result': {
                'protocolVersion': proto,
                'capabilities': {'tools': {'listChanged': False}},
                'serverInfo': {'name': 'sov-agile', 'version': __version__},
            },
        }
    if method == 'ping':
        return 200, {'jsonrpc': '2.0', 'id': identifier, 'result': {}}
    if method == 'tools/list':
        tools = scoped_tool_catalog(scope, authenticated=principal_id is not None)
        return 200, {'jsonrpc': '2.0', 'id': identifier, 'result': {'tools': tools}}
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
                if op == 'po_recall':
                    raise PermissionError('authenticated_principal_required')
                result = server.dispatch_op(store, op, args)
            else:
                result = server.dispatch_authenticated(
                    store, op, args, principal_id=principal_id, scope=scope)
        except PermissionError:
            return 403, jsonrpc_error(identifier, -32003, 'forbidden')
        except (ValueError, KeyError):
            return 200, {'jsonrpc': '2.0', 'id': identifier,
                         'result': _tool_result('invalid_request', is_error=True)}
        except LookupError:
            return 200, {'jsonrpc': '2.0', 'id': identifier,
                         'result': _tool_result('not_found', is_error=True)}
        return 200, {'jsonrpc': '2.0', 'id': identifier,
                     'result': _tool_result(result, is_error=False)}
    return 200, jsonrpc_error(identifier, -32601, 'Method not found')

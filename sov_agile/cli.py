"""Command-line operations and an authenticated MCP stdio transport."""
import argparse
import json
import os
from pathlib import Path
import re
import signal
import sys
from threading import Thread

from . import __version__, db, migrator, server
from .store import AgileStore

# Findings addressed: MCP authenticates a secret before DSN resolution and uses
# the same scope enforcement and identity binding as HTTP RPC.
# Diagnostics expose sanitized exception types only.
# Validation finding: tests and scrub_gate were not run in this read lane.
# No files, credential stores, databases, or services were accessed or changed.
DEFAULT_MIGRATIONS = Path(__file__).resolve().parent.parent / 'migrations'
if (Path(__file__).resolve().parent / 'migrations').is_dir():
    DEFAULT_MIGRATIONS = Path(__file__).resolve().parent / 'migrations'


class _ArgumentParser(argparse.ArgumentParser):
    def print_help(self, file=None):
        super().print_help(file=sys.stderr if file is None else file)

    def print_usage(self, file=None):
        super().print_usage(file=sys.stderr if file is None else file)


def _emit(value, stream=None):
    print(json.dumps(value, separators=(',', ':'), allow_nan=False),
          file=sys.stdout if stream is None else stream, flush=True)


def _diagnostic(error, exc, **fields):
    exception_type = re.sub(r'[^A-Za-z0-9_]', '_', type(exc).__name__)[:80]
    _emit({'error': error, 'exception_type': exception_type or 'Exception',
           **fields}, sys.stderr)


def _error(identifier, code, message):
    return {'jsonrpc': '2.0', 'id': identifier,
            'error': {'code': code, 'message': message}}


def handle_mcp_message(store, message, *, principal_id=None, scope=None) -> dict | None:
    if not isinstance(message, dict):
        return _error(None, -32600, 'Invalid Request')
    identifier = message.get('id')
    valid_id = identifier is None or type(identifier) in (str, int)
    if (message.get('jsonrpc') != '2.0'
            or not isinstance(message.get('method'), str) or not valid_id):
        return _error(None, -32600, 'Invalid Request')
    notification = 'id' not in message
    method, params = message['method'], message.get('params', {})
    if not isinstance(params, dict):
        return None if notification else _error(identifier, -32602, 'Invalid params')
    if notification:
        return None
    try:
        if not isinstance(principal_id, str) or not principal_id.strip():
            raise PermissionError('principal_required')
        if not isinstance(scope, str) or scope not in server.SCOPE_OPS:
            raise PermissionError('scope_required')
        if method == 'initialize':
            result = {'protocolVersion': '2024-11-05', 'capabilities': {'tools': {}},
                      'serverInfo': {'name': 'sov-agile', 'version': __version__}}
        elif method == 'ping':
            result = {}
        elif method == 'tools/list':
            result = {'tools': server.tool_catalog()}
        elif method == 'tools/call':
            op, args = params.get('name'), params.get('arguments', {})
            if not isinstance(op, str) or not isinstance(args, dict):
                return _error(identifier, -32602, 'Invalid params')
            if op not in server.OPERATIONS:
                return _error(identifier, -32602, 'Unknown tool')
            try:
                payload = server.dispatch_authenticated(store, op, args,
                    principal_id=principal_id, scope=scope)
                result = {'content': [{'type': 'text', 'text': json.dumps(
                    payload, allow_nan=False)}], 'isError': False}
            except (PermissionError, ValueError, LookupError) as exc:
                _diagnostic('tool_call_failed', exc)
                reason = ('forbidden' if isinstance(exc, PermissionError) else
                          'invalid_request' if isinstance(exc, ValueError) else 'not_found')
                result = {'content': [{'type': 'text', 'text': reason}], 'isError': True}
        else:
            return _error(identifier, -32601, 'Method not found')
        return {'jsonrpc': '2.0', 'id': identifier, 'result': result}
    except PermissionError as exc:
        _diagnostic('mcp_authentication_failed', exc)
        return _error(identifier, -32001, 'Forbidden')
    except Exception as exc:
        _diagnostic('mcp_request_failed', exc)
        return _error(identifier, -32603, 'Internal error')


def _reject_constant(value):
    raise ValueError('invalid_json_constant')


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate_json_key')
        result[key] = value
    return result


def _load_json(text):
    return json.loads(text, parse_constant=_reject_constant, object_pairs_hook=_unique_object)


def _load_tokens(variable):
    raw = os.environ.get(variable)
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError('tokens_required')
    tokens = _load_json(raw)
    credentials = server.validate_tokens(tokens)
    if not credentials:
        raise ValueError('tokens_required')
    return tokens, credentials


def _silence_stdout():
    sink = open(os.devnull, 'w', encoding='utf-8')
    try:
        descriptor = sys.stdout.fileno()
    except (AttributeError, OSError, ValueError):
        sys.stdout = sink
    else:
        try:
            os.dup2(sink.fileno(), descriptor)
        finally:
            sink.close()


def _stdio(store, principal_id, scope):
    if not isinstance(principal_id, str) or not principal_id.strip():
        raise ValueError('principal_required')
    if not isinstance(scope, str) or scope not in server.SCOPE_OPS:
        raise ValueError('scope_required')
    previous = {}

    def stop(signum, frame):
        raise SystemExit(0)

    try:
        for sig in (signal.SIGTERM, signal.SIGINT):
            previous[sig] = signal.signal(sig, stop)
        for line in sys.stdin:
            try:
                message = _load_json(line)
            except (ValueError, RecursionError) as exc:
                _diagnostic('mcp_parse_failed', exc)
                response = _error(None, -32700, 'Parse error')
            else:
                response = handle_mcp_message(store, message,
                                              principal_id=principal_id, scope=scope)
            if response is not None:
                try:
                    _emit(response)
                except BrokenPipeError:
                    _silence_stdout()
                    return 0
        return 0
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def _expected_tables(directory):
    sql = (Path(directory) / '0001_init.sql').read_text(encoding='utf-8')
    code = migrator._sql_code(sql)
    tables = set(re.findall(
        r'\bCREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?'
        r'(?:public\s*\.\s*)?([a-zA-Z_][a-zA-Z_0-9]*)\s*\(', code, re.I))
    if not tables:
        raise ValueError('migration_table_declarations_missing')
    return {name.lower() for name in tables}


def _status(dsn, directory):
    with db.connect(dsn) as conn:
        conn.execute('SET TRANSACTION READ ONLY')
        return migrator.migration_status(conn, directory)


def _doctor(dsn, directory):
    report = {'ok': False, 'database': None, 'user': None, 'is_superuser': False,
              'migrations': None, 'missing_tables': [], 'missing_views': []}
    try:
        expected = _expected_tables(directory)
        with db.connect(dsn) as conn:
            conn.execute('SET TRANSACTION READ ONLY')
            row = conn.execute(
                'SELECT current_user, current_database(), version()').fetchone()
            report.update(user=row['current_user'], database=row['current_database'])
            role = conn.execute(
                'SELECT rolsuper FROM pg_roles WHERE rolname = current_user').fetchone()
            report['is_superuser'] = bool(role['rolsuper'])
            try:
                report['migrations'] = migrator.migration_status(conn, directory)
            except Exception:
                report['migrations'] = {'error': 'migration_status_failed'}
                raise
            tables = {r['table_name'] for r in conn.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'public' AND table_type = 'BASE TABLE'")}
            views = {r['table_name'] for r in conn.execute(
                "SELECT table_name FROM information_schema.views WHERE table_schema = 'public'")}
            report['missing_tables'] = sorted(expected - tables)
            report['missing_views'] = sorted({'feature_orphans'} - views)
            report['ok'] = (report['migrations']['pending'] == []
                            and not report['missing_tables'] and not report['missing_views'])
    except Exception as exc:
        _diagnostic('doctor_check_failed', exc)
    if report['is_superuser']:
        _emit({'recommendation': 'Use a non-superuser runtime role.'}, sys.stderr)
    _emit(report)
    return 0 if report['ok'] else 1


def _serve(options, dsn):
    tokens, _ = _load_tokens(options.tokens_env)
    httpd = server.create_server(AgileStore(dsn), tokens, host=options.host,
                                port=options.port,
                                allow_non_loopback=options.allow_non_loopback)
    previous = {}
    stopping = False

    def stop(signum, frame):
        nonlocal stopping
        if stopping:
            os._exit(128 + signum)
        stopping = True
        Thread(target=httpd.shutdown, daemon=True).start()

    try:
        for sig in (signal.SIGTERM, signal.SIGINT):
            previous[sig] = signal.signal(sig, stop)
        httpd.serve_forever()
    finally:
        try:
            httpd.server_close()
        finally:
            for sig, handler in previous.items():
                signal.signal(sig, handler)
    return 0


def main(argv=None):
    parser = _ArgumentParser(prog='sov-agile')
    commands = parser.add_subparsers(dest='command', required=True)
    for name in ('migrate', 'doctor', 'serve', 'mcp'):
        command = commands.add_parser(name)
        command.add_argument('--dsn', help='Defaults to db.dsn_from_env()')
        command.add_argument('--migrations-dir', default=str(DEFAULT_MIGRATIONS))
        if name == 'serve':
            command.add_argument('--host', default='127.0.0.1')
            command.add_argument('--port', type=int, default=8772)
            command.add_argument('--tokens-env', default='SOV_AGILE_TOKENS')
            command.add_argument('--allow-non-loopback', action='store_true')
        elif name == 'mcp':
            command.add_argument('--token-env', default='SOV_AGILE_MCP_TOKEN')
            command.add_argument('--tokens-env', default='SOV_AGILE_TOKENS')
    options = parser.parse_args(argv)
    try:
        identity = None
        if options.command == 'mcp':
            _, credentials = _load_tokens(options.tokens_env)
            identity = server.match_token(os.environ.get(options.token_env), credentials)
        dsn = options.dsn if options.dsn is not None else db.dsn_from_env()
        if options.command == 'doctor':
            return _doctor(dsn, options.migrations_dir)
        if options.command == 'migrate':
            with db.connect(dsn) as conn:
                summary = migrator.migrate(conn, options.migrations_dir)
            _emit(summary)
            return 0
        status = _status(dsn, options.migrations_dir)
        if status['pending'] != []:
            _emit({'error': 'pending_migrations'}, sys.stderr)
            return 2
        if options.command == 'serve':
            return _serve(options, dsn)
        store = AgileStore(dsn)
        principal_id, scope = server.resolve_identity(store, identity)
        return _stdio(store, principal_id, scope)
    except Exception as exc:
        _diagnostic('command_failed', exc, command=options.command)
        return 2 if options.command in ('serve', 'mcp') else 1

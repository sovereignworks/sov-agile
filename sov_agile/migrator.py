from hashlib import sha256
from pathlib import Path
import re

from psycopg.pq import TransactionStatus
from psycopg.rows import dict_row


# Finding: 706167696c65 is hexadecimal, not a decimal SQL literal.
# Audit fixes: verify migration filenames and checksums; reject transaction control.
LOCK_KEY = int('706167696c65', 16)
PATTERN = re.compile(r'([0-9]{4})_.+\.sql')
TX_CONTROL = re.compile(r'(?im)^\s*(BEGIN|COMMIT|ROLLBACK)\b')
SQL_TOKEN = re.compile(
    r"--[^\n]*|/\*|(?<![\w$])[eE]'|'|\"|(?<![\w$])\$(?:[A-Za-z_][A-Za-z_0-9]*)?\$"
)


def _sql_code(sql):
    """Mask comments and quoted contents while retaining statement boundaries."""
    parts = []
    position = 0
    while match := SQL_TOKEN.search(sql, position):
        parts.append(sql[position:match.start()].replace(';', '\n'))
        token = match.group()
        end = match.end()
        comment = token.startswith('--') or token == '/*'
        if token == '/*':
            depth = 1
            while end < len(sql) and depth:
                if sql.startswith('/*', end):
                    depth += 1
                    end += 2
                elif sql.startswith('*/', end):
                    depth -= 1
                    end += 2
                else:
                    end += 1
        elif token.startswith('$'):
            closing = sql.find(token, end)
            end = len(sql) if closing < 0 else closing + len(token)
        elif not comment:
            quote = token[-1]
            escaped = token in ("E'", "e'")
            while end < len(sql):
                if escaped and sql[end] == '\\':
                    end += 2
                elif sql[end] == quote:
                    end += 1
                    if end < len(sql) and sql[end] == quote:
                        end += 1
                    else:
                        break
                else:
                    end += 1
        parts.append(' ' if comment else ' quoted_value ')
        position = end
    parts.append(sql[position:].replace(';', '\n'))
    return ''.join(parts)


def _discover(migrations_dir):
    directory = Path(migrations_dir)
    if not directory.is_dir():
        raise RuntimeError('migration_directory_missing')
    migrations = {}
    for path in directory.iterdir():
        match = PATTERN.fullmatch(path.name)
        if not match or not path.is_file():
            continue
        version = int(match.group(1))
        if version < 1:
            raise RuntimeError('migration_version_invalid')
        if version in migrations:
            raise RuntimeError('migration_version_duplicate')
        data = path.read_bytes()
        migrations[version] = (path.name, sha256(data).hexdigest(), data.decode('utf-8'))
    return dict(sorted(migrations.items()))


def _verify(migrations, applied):
    for version, (filename, digest) in applied.items():
        if version not in migrations:
            raise RuntimeError('migration_file_missing')
        if migrations[version][0] != filename:
            raise ValueError('migration_filename_mismatch')
        if migrations[version][1] != digest:
            raise ValueError('migration_checksum_mismatch')
    current = max(applied, default=0)
    if any(version < current and version not in applied for version in migrations):
        raise RuntimeError('migration_order_mismatch')


def migrate(conn, migrations_dir):
    """Apply trusted transaction-compatible SQL using an idle connection."""
    migrations = _discover(migrations_dir)
    if conn.info.transaction_status != TransactionStatus.IDLE:
        raise RuntimeError('migration_requires_idle_connection')
    installed = []
    with conn.transaction():
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute('SET TRANSACTION ISOLATION LEVEL READ COMMITTED')
            cur.execute('SELECT pg_advisory_xact_lock(%s)', (LOCK_KEY,))
            cur.execute('''
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    version INT PRIMARY KEY,
                    filename TEXT NOT NULL,
                    sha256 TEXT NOT NULL,
                    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
                )
            ''')
            cur.execute('SELECT version, filename, sha256 FROM schema_migrations ORDER BY version')
            applied = {row['version']: (row['filename'], row['sha256']) for row in cur.fetchall()}
            _verify(migrations, applied)
            for version, (filename, digest, sql) in migrations.items():
                if version in applied:
                    continue
                if TX_CONTROL.search(_sql_code(sql)):
                    raise ValueError('migration_tx_control_forbidden')
                cur.execute(sql, prepare=False)
                while cur.nextset():
                    pass
                cur.execute(
                    'INSERT INTO schema_migrations (version, filename, sha256) VALUES (%s, %s, %s)',
                    (version, filename, digest),
                )
                applied[version] = (filename, digest)
                installed.append(version)
    return {
        'applied': installed,
        'current_version': max(applied, default=0),
        'total_migrations': len(migrations),
    }


apply_migrations = migrate


def migration_status(conn, migrations_dir):
    """Observe migration history without creating or modifying database objects."""
    migrations = _discover(migrations_dir)
    with conn.transaction():
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute("SELECT to_regclass('schema_migrations') AS relation")
            applied = {}
            if cur.fetchone()['relation'] is not None:
                cur.execute('SELECT version, filename, sha256 FROM schema_migrations ORDER BY version')
                applied = {row['version']: (row['filename'], row['sha256']) for row in cur.fetchall()}
            _verify(migrations, applied)
    return {
        'applied': sorted(applied),
        'pending': [version for version in migrations if version not in applied],
        'current_version': max(applied, default=0),
        'total_migrations': len(migrations),
    }

from contextlib import contextmanager
from hashlib import sha256
import json
import os

import psycopg
from psycopg.pq import TransactionStatus
from psycopg.rows import dict_row


# Validation finding: PostgreSQL execution and scrub_gate were not run.
# No credential stores or SOV databases were accessed and no files were written.


def connect(dsn):
    return psycopg.connect(
        dsn,
        row_factory=dict_row,
        autocommit=False,
        connect_timeout=5,
    )


@contextmanager
def transaction(conn):
    """Own a top-level transaction and commit or roll back on exit."""
    if conn.info.transaction_status != TransactionStatus.IDLE:
        raise RuntimeError('transaction_requires_idle_connection')
    with conn.transaction():
        yield conn


def dsn_from_env():
    dsn = os.environ.get('SOV_AGILE_DATABASE_URL')
    if dsn is None or not dsn.strip():
        raise RuntimeError('database_url_missing')
    return dsn


def sha256_canonical(obj) -> str:
    """Hash strict JSON with sorted string keys and compact UTF-8 encoding."""
    def validate(value):
        if isinstance(value, dict):
            if any(not isinstance(key, str) for key in value):
                raise TypeError('canonical_json_requires_string_keys')
            for item in value.values():
                validate(item)
        elif isinstance(value, list):
            for item in value:
                validate(item)
        elif value is not None and not isinstance(value, (str, bool, int, float)):
            raise TypeError('canonical_json_requires_json_types')

    validate(obj)
    encoded = json.dumps(
        obj,
        sort_keys=True,
        separators=(',', ':'),
        ensure_ascii=False,
        allow_nan=False,
    ).encode('utf-8')
    return sha256(encoded).hexdigest()

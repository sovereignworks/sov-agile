CREATE TABLE agent_handoffs (
    id TEXT PRIMARY KEY,
    sender_id TEXT NOT NULL REFERENCES principals(id),
    recipient TEXT NOT NULL CHECK (recipient ~ '^[A-Za-z0-9][A-Za-z0-9._-]{1,63}$'),
    topic TEXT NOT NULL CHECK (length(trim(topic)) BETWEEN 1 AND 200),
    body TEXT NOT NULL CHECK (length(trim(body)) BETWEEN 1 AND 16000),
    ref_id TEXT NOT NULL DEFAULT '',
    needs_human_approval BOOLEAN NOT NULL DEFAULT FALSE,
    status TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'acked', 'replied', 'closed')),
    reply_text TEXT NOT NULL DEFAULT '',
    replied_by TEXT REFERENCES principals(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_agent_handoffs_recipient_status
    ON agent_handoffs (recipient, status, created_at DESC);

CREATE INDEX idx_agent_handoffs_ref_id
    ON agent_handoffs (ref_id) WHERE ref_id <> '';

-- Strictly non-dispatching, non-authorizing planning records (ideas, plans, rationale-only decisions, roadmap)
-- with explicit per-program scope, stable idempotency keys, optimistic version locks, and revision history.

CREATE TABLE planning_items (
    id TEXT PRIMARY KEY,
    program_code TEXT NOT NULL REFERENCES programs(code),
    kind TEXT NOT NULL CHECK (kind IN ('idea', 'plan', 'decision', 'roadmap')),
    status TEXT NOT NULL DEFAULT 'draft' CHECK (status IN ('draft', 'active', 'superseded', 'rejected', 'archived')),
    title TEXT NOT NULL CHECK (length(trim(title)) BETWEEN 1 AND 200),
    body TEXT NOT NULL CHECK (length(trim(body)) BETWEEN 1 AND 32000),
    rationale TEXT NOT NULL DEFAULT '' CHECK (length(rationale) <= 16000),
    related_refs JSONB NOT NULL DEFAULT '[]'::jsonb,
    superseded_by TEXT REFERENCES planning_items(id),
    idempotency_key TEXT NOT NULL CHECK (length(trim(idempotency_key)) BETWEEN 1 AND 128),
    request_sha256 TEXT NOT NULL CHECK (request_sha256 ~ '^[0-9a-f]{64}$'),
    version INT NOT NULL DEFAULT 1 CHECK (version >= 1),
    created_by TEXT NOT NULL REFERENCES principals(id),
    updated_by TEXT NOT NULL REFERENCES principals(id),
    search_tsv TSVECTOR GENERATED ALWAYS AS (
        to_tsvector('english', coalesce(title, '') || ' ' || coalesce(body, '') || ' ' || coalesce(rationale, ''))
    ) STORED,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (superseded_by IS NULL OR superseded_by <> id),
    CHECK ((status = 'superseded') = (superseded_by IS NOT NULL)),
    UNIQUE (program_code, idempotency_key)
);

CREATE INDEX idx_planning_items_program_kind_status
    ON planning_items (program_code, kind, status, updated_at DESC, id DESC);

CREATE INDEX idx_planning_items_search_tsv
    ON planning_items USING GIN (search_tsv);

CREATE TABLE planning_item_revisions (
    item_id TEXT NOT NULL REFERENCES planning_items(id),
    version INT NOT NULL CHECK (version >= 1),
    kind TEXT NOT NULL CHECK (kind IN ('idea', 'plan', 'decision', 'roadmap')),
    status TEXT NOT NULL CHECK (status IN ('draft', 'active', 'superseded', 'rejected', 'archived')),
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    rationale TEXT NOT NULL DEFAULT '',
    related_refs JSONB NOT NULL DEFAULT '[]'::jsonb,
    superseded_by TEXT REFERENCES planning_items(id),
    change_note TEXT NOT NULL DEFAULT '',
    actor_id TEXT NOT NULL REFERENCES principals(id),
    content_sha256 TEXT NOT NULL CHECK (content_sha256 ~ '^[0-9a-f]{64}$'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (superseded_by IS NULL OR superseded_by <> item_id),
    CHECK ((status = 'superseded') = (superseded_by IS NOT NULL)),
    PRIMARY KEY (item_id, version)
);

CREATE FUNCTION planning_item_revisions_immutable() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION 'planning_item_revisions_append_only';
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_planning_item_revisions_immutable
    BEFORE UPDATE OR DELETE ON planning_item_revisions
    FOR EACH ROW EXECUTE FUNCTION planning_item_revisions_immutable();

REVOKE DELETE, TRUNCATE ON TABLE planning_items FROM PUBLIC;
REVOKE UPDATE, DELETE, TRUNCATE ON TABLE planning_item_revisions FROM PUBLIC;

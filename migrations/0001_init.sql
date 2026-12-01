-- Gate 1: paused sprints and unique delivery retry keys are supported.
-- Validation finding: PostgreSQL 17 tests and scrub_gate were not run in this read lane.
CREATE TABLE principals (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('human', 'po', 'agent', 'service')),
    display_name TEXT NOT NULL,
    model_family TEXT,
    charter_commit_sha TEXT,
    verify_key_ref TEXT,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE programs (
    code TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    owner_principal_id TEXT REFERENCES principals(id),
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'paused', 'archived')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE visions (
    id TEXT PRIMARY KEY,
    program_code TEXT NOT NULL REFERENCES programs(code),
    current_version INT NOT NULL DEFAULT 1,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('draft', 'active', 'superseded', 'archived')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE vision_versions (
    vision_id TEXT NOT NULL REFERENCES visions(id),
    version INT NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    authored_by TEXT REFERENCES principals(id),
    rationale TEXT NOT NULL DEFAULT '',
    content_sha256 TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (vision_id, version)
);

CREATE TABLE mvps (
    id TEXT PRIMARY KEY,
    program_code TEXT NOT NULL REFERENCES programs(code),
    vision_id TEXT NOT NULL REFERENCES visions(id),
    vision_version INT NOT NULL,
    title TEXT NOT NULL,
    success_criteria TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'planned' CHECK (status IN ('planned', 'active', 'shipped', 'archived')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    FOREIGN KEY (vision_id, vision_version) REFERENCES vision_versions(vision_id, version)
);

CREATE TABLE stories (
    id TEXT PRIMARY KEY,
    program_code TEXT NOT NULL REFERENCES programs(code),
    vision_id TEXT NOT NULL REFERENCES visions(id),
    mvp_id TEXT REFERENCES mvps(id),
    parent_story_id TEXT REFERENCES stories(id),
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    tier TEXT NOT NULL DEFAULT 'now' CHECK (tier IN ('now', 'next', 'later')),
    status TEXT NOT NULL DEFAULT 'backlog' CHECK (status IN ('backlog', 'ready', 'in_progress', 'in_review', 'verified', 'blocked', 'done', 'cancelled', 'archived')),
    rank INT NOT NULL DEFAULT 1000,
    labels JSONB NOT NULL DEFAULT '[]'::jsonb,
    current_version INT NOT NULL DEFAULT 1,
    accountable_po_id TEXT REFERENCES principals(id),
    search_tsv TSVECTOR GENERATED ALWAYS AS (
        to_tsvector('english', coalesce(title, '') || ' ' || coalesce(body, ''))
    ) STORED,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX stories_search_tsv_idx ON stories USING GIN (search_tsv);
CREATE INDEX stories_program_status_rank_idx ON stories (program_code, status, rank);

CREATE TABLE story_events (
    id BIGSERIAL PRIMARY KEY,
    story_id TEXT NOT NULL REFERENCES stories(id),
    version INT NOT NULL,
    event_type TEXT NOT NULL,
    actor_id TEXT REFERENCES principals(id),
    correlation_id TEXT,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX story_events_story_created_idx ON story_events (story_id, created_at);

CREATE TABLE sprints (
    id TEXT PRIMARY KEY,
    program_code TEXT NOT NULL REFERENCES programs(code),
    goal TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'planned' CHECK (status IN ('planned', 'active', 'paused', 'closed')),
    budget JSONB NOT NULL DEFAULT '{}'::jsonb,
    started_at TIMESTAMPTZ,
    closed_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE sprint_stories (
    sprint_id TEXT NOT NULL REFERENCES sprints(id),
    story_id TEXT NOT NULL REFERENCES stories(id),
    position INT NOT NULL DEFAULT 0,
    added_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (sprint_id, story_id)
);

CREATE TABLE evidence (
    id TEXT PRIMARY KEY,
    story_id TEXT REFERENCES stories(id),
    story_version INT,
    kind TEXT NOT NULL,
    environment TEXT NOT NULL DEFAULT 'local',
    exit_code INT,
    passed BOOLEAN NOT NULL,
    artifact_sha256 TEXT,
    summary TEXT NOT NULL,
    details JSONB NOT NULL DEFAULT '{}'::jsonb,
    recorded_by TEXT REFERENCES principals(id),
    correlation_id TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE deliveries (
    id TEXT PRIMARY KEY,
    story_id TEXT NOT NULL REFERENCES stories(id),
    story_version INT NOT NULL,
    repo TEXT NOT NULL,
    commit_sha TEXT NOT NULL,
    environment TEXT NOT NULL CHECK (environment IN ('local', 'uat', 'prod')),
    status TEXT NOT NULL CHECK (status IN ('pending', 'verified', 'deployed', 'rolled_back', 'rejected')),
    evidence_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
    correlation_id TEXT,
    delivered_by TEXT REFERENCES principals(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (story_id, repo, commit_sha, environment)
);

CREATE TABLE decisions (
    id TEXT PRIMARY KEY,
    program_code TEXT NOT NULL REFERENCES programs(code),
    title TEXT NOT NULL,
    rationale TEXT NOT NULL,
    alternatives TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('proposed', 'active', 'superseded', 'rejected')),
    superseded_by TEXT REFERENCES decisions(id),
    decided_by TEXT REFERENCES principals(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE approvals (
    id TEXT PRIMARY KEY,
    program_code TEXT NOT NULL REFERENCES programs(code),
    artifact_kind TEXT NOT NULL CHECK (artifact_kind IN ('vision', 'mvp', 'story', 'decision', 'delivery', 'sprint')),
    artifact_id TEXT NOT NULL,
    target_sha256 TEXT NOT NULL CHECK (target_sha256 ~ '^[0-9a-fA-F]{64}$'),
    outcome TEXT NOT NULL CHECK (outcome IN ('approved', 'rejected')),
    verbatim_quote TEXT NOT NULL,
    signer_id TEXT NOT NULL REFERENCES principals(id),
    signature TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE review_requests (
    id TEXT PRIMARY KEY,
    story_id TEXT NOT NULL REFERENCES stories(id),
    target_sha TEXT NOT NULL,
    author_family TEXT NOT NULL,
    required_reviewer_family TEXT,
    status TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'claimed', 'approved', 'changes_requested', 'merged', 'withdrawn', 'invalidated')),
    claimed_by TEXT REFERENCES principals(id),
    claim_expires_at TIMESTAMPTZ,
    verdict_family TEXT,
    verdict_summary TEXT NOT NULL DEFAULT '',
    findings JSONB NOT NULL DEFAULT '[]'::jsonb,
    merge_sha TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE deployment_observations (
    id TEXT PRIMARY KEY,
    delivery_id TEXT NOT NULL REFERENCES deliveries(id),
    kind TEXT NOT NULL CHECK (kind IN ('observation', 'evaluation', 'feedback')),
    severity TEXT NOT NULL DEFAULT 'info' CHECK (severity IN ('info', 'warn', 'blocker')),
    summary TEXT NOT NULL,
    details JSONB NOT NULL DEFAULT '{}'::jsonb,
    proposed_story_id TEXT REFERENCES stories(id),
    recorded_by TEXT REFERENCES principals(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE po_memory (
    id TEXT PRIMARY KEY,
    program_code TEXT NOT NULL REFERENCES programs(code),
    po_principal_id TEXT NOT NULL REFERENCES principals(id),
    entry_kind TEXT NOT NULL CHECK (entry_kind IN ('fact', 'preference', 'decision_summary', 'turn_summary', 'standing_rule')),
    content TEXT NOT NULL,
    provenance TEXT NOT NULL CHECK (provenance IN ('human_authored', 'agent_summarized', 'imported')),
    privacy_tier TEXT NOT NULL DEFAULT 'local_only' CHECK (privacy_tier IN ('local_only', 'external_redacted', 'external_ok')),
    source_ref TEXT NOT NULL DEFAULT '',
    superseded_by TEXT REFERENCES po_memory(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Event inactivity is distinct from stories.updated_at.
CREATE VIEW feature_orphans AS
SELECT s.* FROM stories AS s
WHERE s.status NOT IN ('done', 'archived')
  AND (s.mvp_id IS NULL OR NOT EXISTS (
      SELECT 1 FROM story_events AS e
      WHERE e.story_id = s.id
        AND e.created_at >= now() - interval '3 days'
  ));

-- Authoritative per-story prerequisite list (story IDs in the same program).
ALTER TABLE stories
    ADD COLUMN IF NOT EXISTS depends_on JSONB NOT NULL DEFAULT '[]'::jsonb
    CHECK (jsonb_typeof(depends_on) = 'array');

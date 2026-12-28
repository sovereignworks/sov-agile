-- Authoritative nullable per-story prerequisite list (story IDs in the same program).
-- Semantics (Architect ad7b0c5d):
--   NULL = not explicitly verified (sprint order fallback)
--   []   = confirmed independent (no prerequisites)
--   [...] = explicit prerequisite story IDs
ALTER TABLE stories
    ADD COLUMN IF NOT EXISTS depends_on JSONB DEFAULT NULL
    CHECK (depends_on IS NULL OR jsonb_typeof(depends_on) = 'array');

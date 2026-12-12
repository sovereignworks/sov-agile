-- Enforce at most one active sprint per program at the database layer.
CREATE UNIQUE INDEX IF NOT EXISTS sprints_one_active_per_program_idx
    ON sprints (program_code)
    WHERE status = 'active';

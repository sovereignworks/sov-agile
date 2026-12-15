-- AGILE-DB-RUNTIME explicit minimal grants for non-owner runtime role (schema version 4).
-- Rules:
--   1. NO broad GRANT ... ON ALL TABLES / ALL SEQUENCES.
--   2. NO ALTER DEFAULT PRIVILEGES ... GRANT ... (future migrations must add explicit grants).
--   3. ZERO DELETE privileges on ANY table (0 DELETE statements exist in sov_agile runtime).
--   4. Run as table owner (sovagile) or DB admin inside a single transaction.
-- Replace :runtime_role via psql -v runtime_role=sov_agile_runtime or fixture identifier substitution.

REVOKE CREATE ON SCHEMA public FROM PUBLIC;
REVOKE ALL ON SCHEMA public FROM :runtime_role;
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM :runtime_role;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM :runtime_role;

GRANT USAGE ON SCHEMA public TO :runtime_role;

-- 1. Metadata & read-only view (SELECT only; migrations run strictly as table owner)
GRANT SELECT ON TABLE public.schema_migrations TO :runtime_role;
GRANT SELECT ON TABLE public.feature_orphans TO :runtime_role;

-- 2. Strictly append-only history / audit tables (SELECT, INSERT only; NO UPDATE, NO DELETE)
GRANT SELECT, INSERT ON TABLE public.planning_item_revisions TO :runtime_role;
GRANT SELECT, INSERT ON TABLE public.story_events TO :runtime_role;
GRANT SELECT, INSERT ON TABLE public.vision_versions TO :runtime_role;
GRANT SELECT, INSERT ON TABLE public.sprint_stories TO :runtime_role;

-- 3. Sequence for story_events.id BIGSERIAL (USAGE only; required for INSERT INTO story_events)
GRANT USAGE ON SEQUENCE public.story_events_id_seq TO :runtime_role;

-- 4. Mutable entity tables (SELECT, INSERT, UPDATE; ZERO DELETE)
GRANT SELECT, INSERT, UPDATE ON TABLE public.programs TO :runtime_role;
GRANT SELECT, INSERT, UPDATE ON TABLE public.visions TO :runtime_role;
GRANT SELECT, INSERT, UPDATE ON TABLE public.stories TO :runtime_role;
GRANT SELECT, INSERT, UPDATE ON TABLE public.sprints TO :runtime_role;
GRANT SELECT, INSERT, UPDATE ON TABLE public.review_requests TO :runtime_role;
GRANT SELECT, INSERT, UPDATE ON TABLE public.deployment_observations TO :runtime_role;
GRANT SELECT, INSERT, UPDATE ON TABLE public.po_memory TO :runtime_role;
GRANT SELECT, INSERT, UPDATE ON TABLE public.agent_handoffs TO :runtime_role;
GRANT SELECT, INSERT, UPDATE ON TABLE public.planning_items TO :runtime_role;

-- 5. Current-code SELECT ... FOR SHARE / FOR UPDATE tables (PostgreSQL requires UPDATE privilege for row locks;
--    no UPDATE SQL exists on these tables — documented as Gap #1 in docs/AGILE-DB-RUNTIME-checklist.md):
GRANT SELECT, INSERT, UPDATE ON TABLE public.approvals TO :runtime_role;
GRANT SELECT, INSERT, UPDATE ON TABLE public.evidence TO :runtime_role;
GRANT SELECT, INSERT, UPDATE ON TABLE public.mvps TO :runtime_role;
GRANT SELECT, INSERT, UPDATE ON TABLE public.decisions TO :runtime_role;
GRANT SELECT, INSERT, UPDATE ON TABLE public.deliveries TO :runtime_role;
--    - principals: ZERO INSERT (bootstrap-principals runs as owner); UPDATE required by PG row-locking (FOR SHARE/FOR UPDATE).
GRANT SELECT, UPDATE ON TABLE public.principals TO :runtime_role;

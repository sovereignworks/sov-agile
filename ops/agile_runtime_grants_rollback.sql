-- AGILE-DB-RUNTIME explicit rollback grant revocation for :runtime_role.
-- Run as table owner (sovagile) or DB admin AFTER restoring owner DSN and restarting sovworks-agile.service.

REVOKE ALL ON ALL TABLES IN SCHEMA public FROM :runtime_role;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM :runtime_role;
REVOKE USAGE ON SCHEMA public FROM :runtime_role;

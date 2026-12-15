# AGILE-DB-RUNTIME Migration Checklist & Least-Privilege Grant Specification

**Scope:** Transition `sovworks-agile.service` runtime PostgreSQL 17 connection from table-owner `sovagile` to non-owner role `sov_agile_runtime` (`NOSUPERUSER NOCREATEDB NOCREATEROLE`, owns `0` objects), with zero broad grants and zero `ALTER DEFAULT PRIVILEGES`.

**Canonical grant SQL:** `ops/agile_runtime_grants.sql`
**Rollback SQL:** `ops/agile_runtime_grants_rollback.sql`
**Repeatable CI verification fixture:** `tests/test_agile_db_runtime_fixture.py`

---

## 1. Per-Object Minimal Privilege Matrix (Schema Version 4)

Every privilege below was audited directly against `migrations/0001..0004` and all SQL calls in `sov_agile/*.py`.

| Object | Kind | Granted to `sov_agile_runtime` | Denied | Justification (exact runtime callers) |
|---|---|---|---|---|
| `public` | Schema | `USAGE` | `CREATE` | Required to resolve objects; `CREATE` revoked from `PUBLIC` so runtime cannot create tables/views/functions. |
| `schema_migrations` | Table | `SELECT` | `INSERT`, `UPDATE`, `DELETE` | `doctor` / `migrator.status()` read applied versions; `migrate` runs strictly as table owner `sovagile`. |
| `feature_orphans` | View | `SELECT` | `INSERT`, `UPDATE`, `DELETE` | Queried by `query_backlog(include_orphans=True)` (`store.py:329`) and checked by `doctor` (`cli.py:283`). Fixes HQ gap #2. |
| `story_events_id_seq` | Sequence | `USAGE` | `UPDATE` | Required by `INSERT INTO story_events` (`BIGSERIAL` PK) in `create_story`/`update_story`/`transition_story`. Fixes HQ gap #1. |
| `planning_item_revisions` | Table | `SELECT`, `INSERT` | `UPDATE`, `DELETE` | Append-only revision history (`store_planning.py`); defense-in-depth layered on top of `trg_planning_item_revisions_immutable`. |
| `story_events` | Table | `SELECT`, `INSERT` | `UPDATE`, `DELETE` | Append-only story audit log (`store.py:_event`, `story_history`). |
| `vision_versions` | Table | `SELECT`, `INSERT` | `UPDATE`, `DELETE` | Append-only vision snapshot history (`store.py:_version`, `_artifact_content_sha256`). |
| `approvals` | Table | `SELECT`, `INSERT`, `UPDATE`\* | `DELETE` | Append-only human approvals (`sign_approval`); \*see Gap #1 (PG requires `UPDATE` for `FOR SHARE` in `transition_story`). |
| `evidence` | Table | `SELECT`, `INSERT`, `UPDATE`\* | `DELETE` | Append-only QA evidence (`record_evidence`); \*see Gap #1 (PG requires `UPDATE` for `FOR SHARE` in `record_delivery`). |
| `sprint_stories` | Table | `SELECT`, `INSERT` | `UPDATE`, `DELETE` | Append-only sprint story membership (`plan_sprint`, `list_sprint_stories`). |
| `programs` | Table | `SELECT`, `INSERT`, `UPDATE` | `DELETE` | `upsert_program` (`ON CONFLICT DO UPDATE`), `list_programs`. |
| `visions` | Table | `SELECT`, `INSERT`, `UPDATE` | `DELETE` | `create_vision`, `revise_vision`, `list_visions`, `_scope`. |
| `stories` | Table | `SELECT`, `INSERT`, `UPDATE` | `DELETE` | `create_story`, `update_story`, `transition_story`, `rank_stories`, `query_backlog`, `lint_story`, `story_history`. |
| `sprints` | Table | `SELECT`, `INSERT`, `UPDATE` | `DELETE` | `plan_sprint`, `start/pause/resume/close_sprint`, `list_sprints`, `list_sprint_stories`. |
| `review_requests` | Table | `SELECT`, `INSERT`, `UPDATE` | `DELETE` | `request_review`, `claim_review`, `record_review_verdict`, `record_review_merge`. |
| `deployment_observations` | Table | `SELECT`, `INSERT`, `UPDATE` | `DELETE` | `record_observation`, `propose_feedback_story` (sets `proposed_story_id`). |
| `po_memory` | Table | `SELECT`, `INSERT`, `UPDATE` | `DELETE` | `po_remember` (sets `superseded_by`), `po_recall`. |
| `agent_handoffs` | Table | `SELECT`, `INSERT`, `UPDATE` | `DELETE` | `post_handoff`, `reply_handoff`, `list_handoffs`, `list_handoff_changes` (`trg_agent_handoffs_stamp_xid`). |
| `planning_items` | Table | `SELECT`, `INSERT`, `UPDATE` | `DELETE` | `create_planning_item`, `update_planning_item`, `get_planning_item`, `list_planning_items`. |
| `mvps` | Table | `SELECT`, `INSERT`, `UPDATE`\* | `DELETE` | `create_mvp`, `list_mvps`; \*see Gap #1 (`_scope`/`_get` `FOR UPDATE`). |
| `decisions` | Table | `SELECT`, `INSERT`, `UPDATE`\* | `DELETE` | `record_decision`; \*see Gap #1 (`sign_approval`/`artifact_content_sha256` `_get` `FOR UPDATE`). |
| `deliveries` | Table | `SELECT`, `INSERT`, `UPDATE`\* | `DELETE` | `record_delivery`; \*see Gap #1 (`record_delivery`/`sign_approval`/`propose_feedback_story` `FOR UPDATE`). |
| `principals` | Table | `SELECT`, `UPDATE`\* | `INSERT`, `DELETE` | Runtime never creates principals (`bootstrap-principals` runs as owner `sovagile`); \*see Gap #1 (PG requires `UPDATE` for `FOR SHARE`/`FOR UPDATE` row locks). |

### DELETE Justification
- **Total tables granted `DELETE`: `0 / 20`.**
- Full codebase audit confirmed zero `DELETE` SQL statements exist anywhere in `sov_agile/*.py`. Broad `GRANT ... DELETE ON ALL TABLES` in `.github/workflows/ci.yml` was over-privileged and is intentionally eliminated in `ops/agile_runtime_grants.sql`.

---

## 2. Documented Gaps (Tracked Separately — No Code Rewrite Bundled Here)

1. **Gap #1 — Lock-only `UPDATE` grants on 6 tables (`approvals`, `evidence`, `mvps`, `decisions`, `deliveries`, `principals`):**
   - None of these 6 tables have an `UPDATE` statement in runtime RPCs. Empirically verified on PG 17.12: PostgreSQL requires `UPDATE` privilege for **all** row-locking clauses (`FOR UPDATE` AND `FOR SHARE`), which `sov_agile` issues on `evidence` (`record_delivery`), `approvals` (`transition_story`), `principals` (`sign_approval`/`request_review`/`claim_review`/`record_review_merge`), `mvps`/`decisions` (`_get`), and `deliveries` (`record_delivery`/`_get`).
   - Meanwhile, **`planning_item_revisions`, `story_events`, `vision_versions`, and `sprint_stories`** require ZERO `UPDATE` and ZERO `DELETE` (`SELECT, INSERT` only), and **`schema_migrations` + `feature_orphans`** are strictly `SELECT` only.
   - **Follow-up tightening:** Replace `FOR UPDATE`/`FOR SHARE` on append-only tables (`evidence`, `approvals`) with plain `SELECT` (or add `BEFORE UPDATE OR DELETE` immutability triggers like `planning_item_revisions`) so `UPDATE` can be revoked or trigger-blocked on those tables too.
2. **Gap #2 — Admin CLI separation:**
   - `sov_agile migrate` and `sov_agile bootstrap-principals` MUST continue using the table-owner DSN (`sovagile`), never `sov_agile_runtime`.
3. **Gap #3 — `.github/workflows/ci.yml` ambient CI role switch held separately for workflow-owner review:**
   - `.github/workflows/ci.yml` is intentionally **not** modified in this PR (App-only builder identity lacks `workflows: write` permission). The strict grant enforcement is verified independently in CI via `tests/test_agile_db_runtime_fixture.py` (which provisions its own dedicated disposable PG role with `ops/agile_runtime_grants.sql`, separate from the pre-existing CI role).
   - Switching `.github/workflows/ci.yml` to apply `ops/agile_runtime_grants.sql` to the ambient CI role remains a separate workflow-owner step; production cutover remains blocked pending Mark's explicit authorization.
   - `tests/test_agile_pg17_chaos.py` (`test_least_privilege_runtime_role_cannot_run_ddl_but_runs_all_ops`) now seeds `'tester'` via owner `DSN` and queries `feature_orphans`, passing under both legacy CI grants and strict `ops/agile_runtime_grants.sql` grants.

---

## 3. Future Migrations Contract (`0005_*.sql`+)

- **No `ALTER DEFAULT PRIVILEGES`:** `pg_default_acl` MUST remain empty so newly migrated tables, views, or sequences default to **deny-all** for `sov_agile_runtime`.
- Every PR adding a migration `0005_*.sql`+ MUST:
  1. Run `migrate` as table-owner `sovagile`.
  2. Add explicit minimal per-object grants to `ops/agile_runtime_grants.sql` (justifying any `UPDATE` or `DELETE` in PR notes).
  3. Pass `tests/test_agile_db_runtime_fixture.py` (which verifies zero `DELETE` grants, empty `pg_default_acl`, zero owned objects, and exercises the restricted role end-to-end).

---

## 4. Production Cutover & Rollback Checklist (Mark-Approved Maintenance Window Only)

### Pre-Cutover
- [ ] Mark explicitly authorizes the `AGILE-DB-RUNTIME` maintenance window.
- [ ] Take fresh encrypted backup + verify restore drill `ok=true` (matching M1 standard).
- [ ] Verify `sov_agile_runtime` exists with `rolsuper=f, rolcreatedb=f, rolcreaterole=f`, owns `0` objects, and `pg_default_acl` is empty.
- [ ] Keep `/etc/sovworks/agile_dsn` (owner DSN) backed up at `/etc/sovworks/agile_dsn.owner.bak` (`0400 root:root`).
- [ ] Store runtime DSN separately at `/etc/sovworks/agile_runtime_dsn` (`0400 sovagile:sovagile`) without printing secrets.

### Cutover
- [ ] Apply `ops/agile_runtime_grants.sql` as `sovagile` (or `postgres`) inside a transaction (`-v ON_ERROR_STOP=1 -v runtime_role=sov_agile_runtime`).
- [ ] Run pre-switch **read-only** schema/view diagnostic: `python3 -m sov_agile doctor --dsn-file /etc/sovworks/agile_runtime_dsn` -> expect `ok=true, is_superuser=false, pending=[], missing_views=[]` (note: `doctor` executes `SET TRANSACTION READ ONLY` and validates read-only metadata visibility only, NOT write or sequence privileges).
- [ ] Run a **mandatory** pre-switch reversible write & sequence probe **directly against `/etc/sovworks/agile_runtime_dsn`** inside a rolled-back transaction before switching the service (do **not** substitute `tests/test_agile_db_runtime_fixture.py`, which creates a separate disposable role):
  - Verify `BEGIN; SELECT 1 FROM public.feature_orphans LIMIT 1; INSERT INTO public.agent_handoffs (id, sender_id, recipient, topic, body) VALUES ('probe-rt', 'neon', 'neon', 'probe', 'probe'); SELECT nextval('public.story_events_id_seq'); ROLLBACK;` succeeds (proving `feature_orphans` `SELECT`, `agent_handoffs` `INSERT`, and `story_events_id_seq` `USAGE`; note `nextval` advances the sequence counter safely while `ROLLBACK` leaves zero probe rows).
  - Verify `DELETE FROM stories WHERE id = 'nonexistent'` and `INSERT INTO principals (id, kind, display_name) VALUES ('probe-denied', 'human', 'Denied')` fail with `InsufficientPrivilege`.
- [ ] Point `sovworks-agile.service` to `/etc/sovworks/agile_runtime_dsn`, `daemon-reload`, restart `sovworks-agile.service`.
- [ ] Verify live post-cutover:
  - `/health` `200`, `doctor` `ok=true`
  - Inbox round trip (`list_handoffs` / `list_handoff_changes` / synthetic check)
  - Planning history immutability (`InsufficientPrivilege` on `UPDATE`/`DELETE` `planning_item_revisions` as `sov_agile_runtime`)
  - Story create / `query_backlog(include_orphans=True)` (on synthetic/non-prod test or CI fixture)

### Deterministic Rollback
1. Point `sovworks-agile.service` back to `/etc/sovworks/agile_dsn` (table-owner backup), `systemctl daemon-reload && systemctl restart sovworks-agile.service`.
2. Verify `/health` `200`, `doctor --dsn-file /etc/sovworks/agile_dsn` `ok=true`, and live Inbox `200`.
3. Optionally run `ops/agile_runtime_grants_rollback.sql` (`-v runtime_role=sov_agile_runtime`) to return `sov_agile_runtime` to `0` grants.

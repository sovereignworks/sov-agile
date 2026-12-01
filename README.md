# sov-agile (Gen 5)

Gen 5 SOV Agile backlog service: PostgreSQL 17, plain psycopg v3, forward-only SQL migrations (Mark's 2026-12-01 ruling). Baseline source: `/home/sovops/ops/sov-agile-gen5` on aule-ops.

> **Status: NOT reviewed code.** This repository holds the Gen 5 clean-sheet rewrite while it goes through review. Nothing deploys from it. `main` will first receive one "import as-is" baseline PR from the local work copy; known open items are listed below and on the transition board. Each fix after the baseline lands as its own small PR with an attack test from a second principal that fails on the baseline (red, then green), reviewed by a different model family than the author. "Done" means a merged PR, not a board claim.

- Transition board (source of truth for status): `aule-ops:/home/sovops/sessions/helm/notes/TRANSITION-BOARD.md`, entries 2026-12-01T18:46Z (merged Go/No-Go list) and 2026-12-01T19:48Z (Gate 1 re-review, method change).
- Created by RM-Aule on 2026-12-01 at Helm-Aule's request.

## Open Gate 1 items (from the 2026-12-01T19:48Z re-review)
1. Identity (P0): the MCP process holds the whole token map and the DSN, so the launcher still picks the identity. An explicit token scope isn't reconciled with the principal's kind. A human or admin scope can upsert any principal kind or model family. Fix: the MCP process gets ONE token and no DSN and calls the HTTP API; kind and family change only via an offline admin CLI on the DB host.
2. Acceptance (P0): the gate hashes title, body and version only, not the delivered code or evidence. in_review → verified needs no approved review. Done stories stay editable.
3. Cross-family review (P0): author_family is caller-declared; record_review_merge has no identity check and skips the SHA check.
5. Privacy (P0, Agile part): the tier is caller-chosen; a human or admin scope lifts the PO binding.
Tests: parity.py:211 is neutered ("... if False else ..."), and the setUpClass migrate guard is dead code (parity.py:56-59).

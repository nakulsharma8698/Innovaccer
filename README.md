# Cobalt Springs Ingest & Merge Service

Spring Boot 3 + SQLite service for idempotent event-time ingestion and consent-aware outreach ranking.

## Run
- Tests: `mvn test`
- App: `mvn spring-boot:run`
- Docker: `docker build -t cobalt-ingest . && docker run -p 8080:8080 cobalt-ingest`

## Assumptions
- Records are scoped by `X-Tenant-Id` (default: `cobalt-springs`).
- Unrecognized `outreach_opt_out` values fail safe to `true` (do not contact).
- Synthetic sex/name/gap quirks are preserved rather than dropped.

## Data Issues Found & Impact
- Messy `outreach_opt_out` encodings (`Y`, `yes`, `TRUE`, `1` vs `N`, `no`, `0`, `""`) normalized to boolean.
- Cross-page near-duplicates (e.g., Rasmussen, Lindgren, Whitcomb pairs) flagged as an entity-resolution risk for double outreach.
- Post-snapshot `closes_gap` claims (`2026-12-11`–`2026-12-14` vs `2026-12-10`) applied by event time; `informational` claims do not close gaps.
- `deceased` and `pending` members stay stored in `golden_members` but are excluded from outreach lists.

## Cut List
- Fuzzy entity resolution/aliasing, auth middleware, and a dedicated metrics/DLQ UI.

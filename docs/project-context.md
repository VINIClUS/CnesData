# CnesData — Project Context

> Living document. Last updated: 2026-12-23.
> Audience: developers, operators, and future AI sessions that need the
> project shape without rediscovering the whole repository.

## What This Project Is

CnesData is a distributed data platform for Brazilian public-health data
reconciliation. It captures raw municipal SUS data at the edge, lands it in a
central multi-tenant platform, and exposes canonical contracts for downstream
processing and audit services.

Pilot municipality: Presidente Epitacio/SP (`tenant_id=354130`, CNPJ
`55.293.427/0001-17`). The architecture is multi-municipality by design:
the tenant comes only from the credential (Bearer + membership, or the agent
mTLS certificate) and is scoped with `cnes_domain.kernel.set_tenant_id()`.

Current repository scope:

- Edge extraction agent in Go (`apps/dump_agent_go`)
- Central API and dashboard (`apps/central_api`, `apps/web_dashboard`)
- Canonical contracts and storage/adapters (`packages/cnes_contracts`,
  `packages/cnes_domain`, `packages/cnes_infra`)
- Data processor worker (`apps/data_processor`): normalize, reconcile and
  materialize per source
- Billing worker (`apps/billing_worker`)

Out of scope for this repo: the rules/audit service that consumes the published
serving documents.

## Why It Exists

Municipal CNES data and national DATASUS/CNES data often diverge. Those
differences affect SUS funding, workforce planning, legal compliance, and audit
readiness. Before this project, reconciliation was manual: operators exported
local Firebird data, checked national data by hand, and assembled findings in
spreadsheets.

CnesData exists to make that process deterministic and repeatable:

- Capture source data near the municipality instead of requiring central
  Firebird access.
- Preserve provenance by source (`CNES_LOCAL`, `CNES_NACIONAL`, `SIHD`,
  `BPA_MAG`, `SIA_LOCAL`).
- Store raw manifests and published serving documents under tenant isolation.
- Let audit rules run downstream against stable contracts instead of raw source
  schemas.

## Current Architecture

The current implementation is a monorepo with shared packages and deployable
apps.

The runtime has a single profile, `PROFILE=aws` (DynamoDB, S3, Step
Functions, Cognito); the former `local` profile (SQLite + filesystem) was retired.

1. `dump_agent_go` extracts CNES Firebird, SIHD, BPA-Mag and SIA DBF into raw
   Parquet and publishes raw manifests through `central_api` (`/api/v1/edge/*`).
2. `central_api` serves raw edge jobs, the dashboard and serving reads, OAuth
   device activation, certificate provisioning/rotation and billing.
3. `data_processor` runs normalize, reconcile and materialize per source and
   moves the serving pointer `current`, unless it already points to a newer run.
4. The dashboard reads only the current serving document.

See `docs/architecture.md` for the more detailed system model and deploy target.
Run states are in `docs/architecture/run-states.md`, the run saga in
`docs/architecture/run-saga.md`, and the route map in `docs/architecture/edge-and-contracts.md`.
The reasons behind the main choices are in the [decision records](adr/README.md).

## Source Contracts

Raw source types are defined in `packages/cnes_contracts/src/cnes_contracts/manifests/raw.py`.

| Source type | Meaning | File subtypes |
|---|---|---|
| `CNES_LOCAL` | Municipal CNES Firebird extract | `CNES_VINCULO` |
| `CNES_NACIONAL` | National CNES raw DATASUS contract | `CNES_VINCULO` |
| `SIHD` | Hospital AIH production | `SIHD_INTERNACAO`, `SIHD_PROC_AIH` |
| `BPA_MAG` | BPA-Mag Firebird extract | `BPA_C`, `BPA_I` |
| `SIA_LOCAL` | Local SIA DBF extract | `DIM_SIGTAP`, `DIM_MUNICIPIO`, `SIA_APA`, `SIA_BPI`, `SIA_BPIHST` |

Contract artifacts:

- OpenAPI: `docs/contracts/openapi.json`
- JSON Schemas: `docs/contracts/schemas/`
- Regeneration scripts: `scripts/gen_openapi.py`, `scripts/gen_contracts.py`

## Historical Audit Context

Earlier versions of this project produced Excel/CSV reconciliation reports from
a monolithic CLI (`src/main.py`). That flow was removed during the monorepo
migration. The audit concepts remain useful domain context, but the rules now
belong to an external service.

Historical rule families:

| Family | Examples | Current home |
|---|---|---|
| Local CNES quality | invalid CPF, zero workload, duplicate professional allocation | External rules service |
| Local vs national CNES | establishment/professional missing on either side, CBO mismatch, workload delta | External rules service |
| HR/payroll cross-check | ghost payroll, missing CNES registration | Planned external workflow |
| Team-level audit | ESF/EAP/ESB composition and INE mismatches | Conceptual, blocked by source mapping |

Important historical discoveries still matter:

- Firebird CNES uses legacy WIN1252 data; sanitize before writing UTF-8 Parquet.
- CNES extraction cannot be simplified into a single join because of the known
  Firebird 2.5 join issue around team tables; keep the three-query merge.
- National CNES does not expose CPF; CNS is the cross-source professional key.
- Provenance must stay explicit. Do not silently merge local and national data.

## Technical Environment

| Component | Current value |
|---|---|
| Python | 3.13 |
| Python workspace | `uv` monorepo |
| Go edge agent | Go 1.26 |
| Frontend | Bun 1.3, React, Vite, TanStack Router/Query |
| Central API | FastAPI; Cognito OIDC |
| Control plane | DynamoDB |
| Object storage | S3 |
| Processing | Step Functions + ECS Fargate |
| Edge runtime | Windows Service target, Linux supported for dev/CI |
| Observability | stdlib structured logs; optional OTel |
| Generated contracts | OpenAPI + JSON Schema under `docs/contracts/` |

## Current Operational State

Implemented and useful now:

- Go edge extractors and Parquet writers for the active source families.
- Raw edge jobs, raw manifests and per-source normalize/reconcile/materialize
  for CNES (local + national), SIHD, BPA and SIA.
- Pointer-only serving reads for the dashboard; dashboard access by memberships.
- Certificates, refresh tokens and public leads in DynamoDB; device
  flow in memory.
- Quality suites for Python, Go and frontend paths.

Known boundaries:

- MIG-014 (#280) removed PostgreSQL/Alembic, the legacy MinIO storage,
  BigQuery and Keycloak; access requests, `/dashboard/tenants`, agent
  status/runs, the SQL audit log and QueryCounter/N+1 were retired without a
  target equivalent.
- The VPS dev stack was retired on 2026-12-06. Production is promoted by
  Jenkins since 2026-12-16; the legacy VPS stack left the repo in #691 Phase 6.
- Rules/audit output is intentionally external to this repository.

## New Session Guide

When starting work:

1. Read `README.md` for the current repo map and quick start.
2. Read `docs/architecture.md` for system contracts and data flow.
3. Read the nearest `apps/<app>/CLAUDE.md` or `packages/<pkg>/CLAUDE.md`
   before editing inside an app/package.
4. Use `docs/development.md` for commands that mirror CI.
5. Consult data dictionaries before changing source mappings or test fixtures:
   `docs/data-dictionary-cnes.md`,
   `docs/data-dictionary-firebird-bigquery.md`,
   `docs/data-dictionary-bpa.md`,
   `docs/data-dictionary-sia.md`,
   `docs/data-dictionary-sihd-hospital.md`.

Do not reintroduce the removed monolithic CLI, implicit source fallback, or
Excel/CSV report generation as current architecture.

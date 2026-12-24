# cnes_contracts — Canonical contracts package

## Executive Summary

Single source of truth for domain contracts: pydantic v2 models for the canonical dims/fatos and for
the raw → normalize → reconcile → materialize manifests (raw, output, run, serving). JSON Schema
exported to `docs/contracts/schemas/` (`scripts/gen_contracts.py`) for non-Python consumers; the Go
agent client is generated from `docs/contracts/openapi.json`. Zero infra dependency — pure types.

## Module Map

| File | Contents |
|---|---|
| `dims.py` | `Profissional`, `Estabelecimento`, `ProcedimentoSUS`, `CBO`, `CID10`, `Municipio`, `Competencia` |
| `fatos.py` | `VinculoCNES`, `ProducaoAmbulatorial`, `Internacao`, `ProcedimentoAIH` |
| `manifests/raw.py` | `SourceType`, `SnapshotMode`, `RawManifest` |
| `manifests/outputs.py` | `OutputManifest`, `RunManifest`, `ServingDocument` |
| `manifests/processing.py` | `NormalizeRequest`/`Result`, `ReconcileRequest`/`Result`, `MaterializeRequest`/`Result` |
| `manifests/validation.py` | `validate_utc`, `manifest_sha256`, `validate_object_key` |
| `export.py` | `export_all(target_dir)` JSON Schema generator |

## Conventions

- All pydantic models use `ConfigDict(frozen=True, strict=True)`.
- Field constraints are explicit (`pattern=`, `ge=`, `le=`, `Literal`).
- Surrogate key fields: `sk_*: int = Field(gt=0)`.
- Monetary: `BIGINT` cents via `int = Field(ge=0)`, name suffix `_cents`.

## Gotchas

- `strict=True` rejects `1.0` for `int` fields — always pass `int`.
- `frozen=True` means `.model_copy(update=...)` is required for mutations.

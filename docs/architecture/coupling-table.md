# Tabela de acoplamento

Arquivo gerado: não edite à mão. Ele lista quantos módulos dependem de cada componente Python e
de quantos módulos próprios partem dependências. Leia junto com
[a interpretação](coupling.md), que explica as colunas.

- Commit de origem (o último que mudou o código medido): `13bb719bf415cfa77021cf65e0f6ec3f4b1f8189`
- Data do commit: 2026-12-24
- Para regenerar, com o código já commitado:

```bash
uv run python -m scripts.quality.fitness.coupling_table > docs/architecture/coupling-table.md
```

| Componente | Ca | Ce | I | A | D |
|---|---:|---:|---:|---:|---:|
| `billing_worker` | 0 | 3 | 1.00 | 0.57 | 0.57 |
| `central_api` | 0 | 8 | 1.00 | 0.00 | 0.00 |
| `central_api.auth` | 4 | 1 | 0.20 | 0.50 | 0.30 |
| `central_api.http` | 13 | 2 | 0.13 | 0.00 | 0.87 |
| `central_api.repositories` | 0 | 0 | - | - | - |
| `central_api.routes` | 3 | 20 | 0.87 | 0.07 | 0.06 |
| `central_api.schemas` | 3 | 1 | 0.25 | 0.00 | 0.75 |
| `central_api.services` | 9 | 12 | 0.57 | 0.12 | 0.30 |
| `central_api.serving` | 2 | 0 | 0.00 | 0.00 | 1.00 |
| `cnes_contracts` | 5 | 1 | 0.17 | 0.00 | 0.83 |
| `cnes_contracts.manifests` | 22 | 0 | 0.00 | 0.00 | 1.00 |
| `cnes_domain` | 0 | 0 | - | - | - |
| `cnes_domain.auth` | 5 | 1 | 0.17 | 0.29 | 0.55 |
| `cnes_domain.billing` | 0 | 0 | - | - | - |
| `cnes_domain.billing.core` | 61 | 8 | 0.12 | 0.30 | 0.59 |
| `cnes_domain.billing.inbox` | 18 | 2 | 0.10 | 0.60 | 0.30 |
| `cnes_domain.billing.revocation` | 9 | 2 | 0.18 | 0.50 | 0.32 |
| `cnes_domain.contracts` | 2 | 0 | 0.00 | - | - |
| `cnes_domain.control_plane` | 66 | 4 | 0.06 | 0.00 | 0.94 |
| `cnes_domain.environment_gate` | 12 | 1 | 0.08 | 0.18 | 0.75 |
| `cnes_domain.execution` | 13 | 1 | 0.07 | 1.00 | 0.07 |
| `cnes_domain.kernel` | 49 | 0 | 0.00 | 0.00 | 1.00 |
| `cnes_domain.models` | 1 | 1 | 0.50 | - | - |
| `cnes_domain.orchestration` | 11 | 4 | 0.27 | 0.04 | 0.69 |
| `cnes_domain.outbox` | 1 | 1 | 0.50 | 0.50 | 0.00 |
| `cnes_domain.pipeline` | 2 | 0 | 0.00 | 0.00 | 1.00 |
| `cnes_domain.ports` | 12 | 1 | 0.08 | 0.73 | 0.19 |
| `cnes_domain.processing` | 0 | 1 | 1.00 | 0.00 | 0.00 |
| `cnes_domain.public_leads` | 2 | 0 | 0.00 | 0.33 | 0.67 |
| `cnes_domain.runtime` | 22 | 0 | 0.00 | 0.25 | 0.75 |
| `cnes_domain.source_catalog` | 6 | 4 | 0.40 | 0.00 | 0.60 |
| `cnes_infra` | 5 | 1 | 0.17 | 0.00 | 0.83 |
| `cnes_infra.audit` | 2 | 1 | 0.33 | 0.00 | 0.67 |
| `cnes_infra.auth` | 11 | 5 | 0.31 | 0.00 | 0.69 |
| `cnes_infra.aws` | 6 | 7 | 0.54 | 0.02 | 0.44 |
| `cnes_infra.billing` | 0 | 0 | - | - | - |
| `cnes_infra.billing.catalog` | 5 | 6 | 0.55 | 0.00 | 0.45 |
| `cnes_infra.billing.core` | 38 | 5 | 0.12 | 0.00 | 0.88 |
| `cnes_infra.billing.disabled` | 2 | 1 | 0.33 | 0.00 | 0.67 |
| `cnes_infra.billing.quota` | 10 | 9 | 0.47 | 0.00 | 0.53 |
| `cnes_infra.billing.revocation` | 4 | 4 | 0.50 | 0.22 | 0.28 |
| `cnes_infra.billing.settings` | 10 | 1 | 0.09 | 0.00 | 0.91 |
| `cnes_infra.billing.stripe` | 3 | 10 | 0.77 | 0.21 | 0.02 |
| `cnes_infra.billing.wiring` | 5 | 3 | 0.38 | 0.08 | 0.54 |
| `cnes_infra.control_plane` | 43 | 3 | 0.07 | 0.00 | 0.93 |
| `cnes_infra.control_plane_store` | 6 | 16 | 0.73 | 0.00 | 0.27 |
| `cnes_infra.executor` | 6 | 2 | 0.25 | 0.00 | 0.75 |
| `cnes_infra.ingestion` | 1 | 3 | 0.75 | 0.25 | 0.00 |
| `cnes_infra.object_store` | 3 | 1 | 0.25 | 0.00 | 0.75 |
| `cnes_infra.observability` | 3 | 0 | 0.00 | 0.00 | 1.00 |
| `cnes_infra.public_leads` | 1 | 1 | 0.50 | 0.00 | 0.50 |
| `data_processor` | 0 | 7 | 1.00 | 0.00 | 0.00 |
| `data_processor.adapters` | 5 | 3 | 0.38 | 0.00 | 0.62 |
| `data_processor.orchestration` | 4 | 5 | 0.56 | 0.00 | 0.44 |
| `data_processor.pipeline` | 6 | 7 | 0.54 | 0.00 | 0.46 |
| `data_processor.sources` | 0 | 0 | - | - | - |
| `data_processor.sources.bpa` | 1 | 4 | 0.80 | 0.00 | 0.20 |
| `data_processor.sources.sia` | 1 | 5 | 0.83 | 0.00 | 0.17 |
| `data_processor.sources.sihd` | 1 | 4 | 0.80 | 0.00 | 0.20 |

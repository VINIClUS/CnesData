# cnes_infra — Infra adapters (AWS + external APIs)

## Executive Summary

Implementações concretas dos Ports declarados em `cnes_domain`. Conecta a
infra real do perfil `aws` (DynamoDB,
S3, Step Functions, Cognito) e as fontes externas (DATASUS raw, Dados Abertos). Depende de
`cnes_domain`; apps deployáveis usam este pacote via DI pelos Ports — nunca
importam classes concretas diretamente (exceto factories no bootstrap).

## Scope

- **Control plane:** `control_plane/` (kit neutro: chaves, codec, transação) e
  `control_plane_store/` (adapter: tenants, memberships, jobs raw, runs, publicação, outbox, gate)
- **Object store:** `object_store/s3.py`
- **Auth:** certificados e refresh tokens em DynamoDB,
  OIDC (Cognito), device codes/access tokens em memória
- **Leads públicos:** `public_leads/dynamodb.py`
- **Ingestion clients:** DATASUS CNES raw (`datasus_cnes_raw`) e Dados Abertos CNES
- **Telemetry:** init OTel (opcional — pragmas no cover se SDK não instalado)
- **Config:** `_exigir`, `_exigir_inteiro`, lazy lookups com `@lru_cache`

Dependências entre os módulos: [coupling.md](../../docs/architecture/coupling.md).

## Conventions

- De fora, importe só a fachada do componente (`from cnes_infra.auth import ...`); o
  import-linter barra o módulo interno. Exceção: os frames isolados, que importam direto
- Cada adapter implementa um Port de `cnes_domain`; os adapters AWS passam pela
  suíte de conformidade (`scripts/ci_phase2_adapters.sh`)
- Toda chave de control plane/object store é escopada pelo tenant
  (partição `TENANT#<hex(tenant)>` no DynamoDB, via `dynamodb_keys.key_component`)
- `stripe`/`botocore` só são importados nos ramos que precisam deles
- OTel é **opcional** — imports em try/except com `# pragma: no cover -
  otel optional` quando aplicável

## Module Map

| Path | Responsabilidade |
|---|---|
| `aws/mode_canary.py` | `ModeCanaryContext`: provider de admissão sintética (record+control fortes, #499) |
| `ingestion/cnes_oficial_web_adapter.py` | API de Dados Abertos do Ministério da Saúde (CNES oficial) |
| `ingestion/datasus_cnes_raw.py`, `datasus_cnes_transport.py` | CNES nacional raw DATASUS (DBC) |
| `control_plane_store/dynamodb_adapter.py` | `ControlPlanePort` (memberships, jobs, runs, outbox) |
| `control_plane_store/dynamodb_access_requests.py` | Pedidos de acesso municipal e a membership `viewer` criada na aprovação |
| `control_plane_store/dynamodb_gate_updates.py` | Updates condicionais do gate: liberação do permit e devolução da tentativa recusada |
| `object_store/s3.py` | `ObjectStorePort` |
| `auth/dynamodb_*` | Certificados, refresh tokens e memberships |
| `public_leads/dynamodb.py` | Leads do formulário público |
| `telemetry.py` | `init_telemetry(service)` |
| `config.py` | `API_*`, `COMPETENCIA_*`, `_LAZY_ATTRS` |
| `auth/oidc.py`, `auth/jwt.py` | Verificação do JWT OIDC (Cognito) |
| `auth/userinfo.py` | Nome e e-mail verificado pelo `userinfo` do emissor; falha vira identidade vazia |
| `auth/cert_extensions.py` | OIDs `tenant_id`/`agent_id` do PEN IANA 67386 + codec DER UTF8String estrito (`docs/contracts/agent-certificate-oids.md`) |
| `billing/settings/` | `BillingSettings.from_mapping` (compõe `parse_profile`) + `BillingConfigurationError` |
| `billing/wiring/enforcement.py` | `build_entitlement_gate` (off/shadow/enforce, observador de shadow) + `build_execution_callbacks` |
| `billing/core/keys.py`, `dynamodb_items.py` | Chaves e codec DynamoDB de billing; mapeiam botocore para `BillingDependencyError` |
| `billing/catalog/`, `billing/wiring/cache.py` | Snapshot, catálogo de contas/planos, cache local ≤ 60 s |
| `billing/quota/` | Livro de cota: `QuotaLedger` em `dynamodb_quota_ledger.py`; ações sobre itens já lidos em `dynamodb_quota_actions.py`; codec privado `_dynamodb_quota_items.py`, só o ledger importa |
| `billing/quota/dynamodb_quota_counters.py` | Semente `CAPACITY` na criação da conta, pendente de tenant sem conta, contagem em off/shadow e leitura forte |
| `billing/disabled/` | Adapters sem medição de `BILLING_MODE=disabled` (sem rede nem secrets) |
| `billing/wiring/composition.py` | `build_secret_provider` (cliente `secretsmanager` só em `stripe`), `StripeRuntimeSettings`, `build_stripe_billing` (API e `billing_worker`) |
| `billing/core/audit_outbox.py` | `DynamoBillingAudit`: `BillingAuditPort` no outbox canônico (tenant `_billing`) |
| `billing/stripe/stripe_gateway.py`, `secrets_manager.py`, `webhook_*.py`, `projector.py`, `recovery*.py` | Stripe (BIL-020/021); `stripe`/`botocore` só importados no ramo `stripe` |
| `billing/stripe/reconciliation.py`, `snapshot_mapping.py`, `billing/core/metrics.py`, `reconciliation_cursor.py` | Reconciliação Stripe (drift por CAS, cursor retomável), mapeamento compartilhado com o projector, métricas EMF (BIL-023) |
| `control_plane_store/dynamodb_billing.py` | Extensões billing do `ControlPlanePort` (companion, run sem medição, claim) |
| `control_plane/dynamodb_transaction.py` | `execute_transaction` de chaves únicas, sem pydantic (child `-I` do application gate, #473) |
| `executor/step_functions_probe.py` | `StepFunctionsExecutionProbe` e `ProcessorExecutionUnavailable`, sem pydantic (#473) |

## Gotchas

- **`_LAZY_ATTRS` com `@lru_cache`:** `_firebird_db_path`,
  `_firebird_db_password`, `_firebird_dll`. Testes que
  mudam env precisam chamar `.cache_clear()` antes do access.
- **`load_dotenv(override=False)`** no topo de `config.py` repopula env a
  partir de `.env` em IMPORT time. Se `monkeypatch.delenv` rodar antes do
  import, a env é restaurada silenciosamente. **Ordem correta:** importar
  `cnes_infra.config` primeiro, depois `monkeypatch.delenv(...)`.
- **Capacidade conta em todo modo `stripe`:** `agent_count`/`tenant_count` nascem na
  criação da conta (`tenant_count=1`; 0 sem tenant inicial); off/shadow somam na escrita
  do agente/tenant novo e `enforce` falha fechado (`capacity_not_seeded`) sem o item. Ver runbook
  `billing-reconciliation.md#capacidade-agentes-e-tenants`.

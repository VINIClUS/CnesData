# cnes_domain — Domain core (pure, zero-infra)

## Executive Summary

Biblioteca de tipos, protocolos e primitivas do domínio. **Zero dependências
de infra** (nada de boto3, httpx, fdb). Define o contrato entre
os 3 apps Python (`central_api`, `data_processor`, `billing_worker`) via PEP 544 Protocols e
modelos Pydantic. É consumida por `cnes_infra` (implementações concretas) e direta ou
indiretamente por esses apps. Quem depende do quê:
[coupling.md](../../docs/architecture/coupling.md).

## Scope

- **Ports (Protocols):** `ControlPlanePort`, `ObjectStorePort`, `ServingAccessPort`,
  `ProcessorExecutorPort`, `AuditSinkPort`, `PublicLeadStore`, `RefreshTokenStore`,
  gate de ambiente, `UnitOfWorkPort` e repositories de ingestão
- **Models:** `ExtractionIntent`, `ExtractionParams`, request/response de API
- **Contracts:** sets de colunas canônicas (CNES + SIHD)
- **Pipeline primitives:** `CircuitBreaker` (sync + async, thread-safe)
- **Processing:** `transformer.transformar()` (pipeline CPF),
  `row_mapper` (raw→dims/fato)
- **Tenant context:** `set_tenant_id()` / `get_tenant_id()` via ContextVar
- **Competência:** parsing YYYY-MM + validação
- **Observability:** `tracer` OTel (no-op se SDK não instalado)

## Conventions

- **Fora do componente, importe a fachada** (`from cnes_domain.kernel import TenantId`), nunca o
  módulo. O `.importlinter` reprova o atalho. A fachada exporta só o que tem uso externo. A raiz
  `cnes_domain` não exporta nada. Exceção: `orchestration/mode_canary.py`, que os frames isolados
  importam direto. Regras em [ADR 0009](../../docs/adr/0009-componentes-e-fachadas.md)
- **Nada aqui pode importar de `cnes_infra`, `boto3`, `httpx`, `fdb`**
- Ports são Protocols (PEP 544), não ABCs — `@runtime_checkable` só onde há
  `isinstance` (ex.: `billing/core/ports.py`)
- Funções de processing recebem/retornam `polars.DataFrame`
- 100% branch coverage é gate de CI para este pacote
- `_LAZY_ATTRS` em `cnes_infra.config` não tem equivalente aqui — domínio
  não lê env vars diretamente (receber via parâmetro)
- Contratos `icontract` só em função pura escalar, com condição nomeada e tipada (lambda
  quebra o pyright strict). Função viva recebe o contrato por chamada
  (`f = icontract.ensure(cond)(_f)`), porque o mutmut pula função decorada. Todo alvo dos
  `MODULES` de `scripts/quality/adapters/crosshair.py` (`nightly.d/70`) entra em `TARGETS` se
  o CrossHair acha uma semente própria a 20 s de CPU por condição; senão, em `RUNTIME_ONLY`.
  Alvo de `TARGETS` que levanta por desenho leva uma linha `:raises X:` na implementação,
  mesmo privada: é o formato que o CrossHair lê (ver `docs/quality/formal-and-contracts.md`).

## Module Map

| Path | Responsabilidade |
|---|---|
| `contracts/columns.py` | Colunas canônicas CNES (set + listas) |
| `contracts/sihd_columns.py` | Colunas canônicas SIHD / AIH |
| `source_catalog/` | Pipelines por fonte (`bpa`, `sia`, `sihd`) e `build_source_catalog()` em `registry.py` |
| `orchestration/dispatch_start.py` | Início do dispatch: claim, envio ao executor e bind |
| `orchestration/dispatch_compensation.py` | Falha após o envio: `compensate_failed_start` para a execução, salvo onda concluída ou bind gravado; `record_refused_start` marca o envio recusado no semáforo e `close_refused_start` fecha o dispatch dele; `supersedes` reconhece o permit de geração superada |
| `outbox/dispatcher.py` | `dispatch_once`: entrega da outbox ao `AuditSinkPort` |
| `orchestration/mode_canary.py` | Namespace reservado `prod-canary-`, binding, record/control/ticket fechados (#499) |
| `contracts/schemas.py` | PEP 544 Protocols para DataFrames canônicos |
| `models/api.py` | Pydantic: `JobStatusResponse`, `AcquireJobRequest`, `HeartbeatRequest` etc. |
| `models/extraction.py` | `ExtractionIntent` enum + `ExtractionParams` (regex CNES/IBGE) |
| `pipeline/circuit_breaker.py` | Thread-safe CB com `call()` + `call_async()` |
| `ports/control_plane.py` | `ControlPlanePort` + `TypedRawQueryPort` |
| `ports/object_store.py` | `ObjectStorePort` + `ObjectStat` |
| `ports/serving.py` | `ServingAccessPort` |
| `execution/` | `ProcessorExecutorPort`, mensagens de run e `ExecutionStatus` (`status.py`, sem pydantic) |
| `environment_gate/` | Fence, semáforo e quota mensal: regras (`gate.py`, `execution_quota.py`) e ports |
| `ports/repository.py` | Repositories de ingestão (estabelecimento, profissional, equipe) |
| `ports/storage.py` | `UnitOfWorkPort`, storage ports e `Null*` |
| `control_plane/dispatch_identity.py` | `require_dispatch_id` e `request_json_sha256`, sem pydantic (#473) |
| `processing/transformer.py` | Pipeline CPF (strip_chars → replace_all \D → pad_start → RQ-002), flag CH zero |
| `processing/row_mapper.py` | DataFrame → row dicts (`mapear_estabelecimentos`, `mapear_profissionais`, `mapear_vinculos`, `extrair_fonte`) |
| `kernel/` | O que todos usam: `TenantId`, validadores de chave, ContextVar do tenant, competência |
| `runtime/` | Perfil e modo de billing (`profiles.py`), `validar_formato` (`config.py`), `tracer` OTel |
| `auth/`, `public_leads/` | Certificados e refresh token; captação pública: regras, erros e ports |
| `billing/core/models.py`, `commands.py`, `execution.py` | Domínio de billing imutável (snapshot, quotas, companion `RunBillingState`) |
| `billing/core/policy.py`, `gate.py` | `EntitlementPolicy(mode)` + `EntitlementGate` (leitura forte, nega com `EntitlementDenied`) |
| `billing/core/shadow.py` | `ShadowEntitlementObserver`: negação hipotética de shadow vira audit; nunca levanta |
| `billing/inbox/`, `billing/revocation/` | Webhooks e recuperação Stripe, com seus ports; revogação de runs |
| `billing/core/execution_policy.py` | `BillingConcurrencyPolicy`, `BillingExecutionStarted`, `apply_execution_binding` (CAS do companion) |

## Gotchas

- **CircuitBreaker lock não cruza await:** usa `threading.Lock`. Seção
  crítica pequena e não contém `await` — seguro em async.
- **`call()` é só para função síncrona e `call_async()` só para coroutine:** misturar levanta
  `TypeError`.
- **Backoff expoente capado em `_MAX_BACKOFF_EXPONENTE=30`:** evita
  `OverflowError` quando `_falhas_consecutivas > 1023` (Python `2**N` para
  float). Sem isso, o breaker quebra em cenários de contenção prolongada.
- **Transformer CPF ordem:** `strip_chars → replace_all(r"\D", "") →
  pad_start(11, "0") → _aplicar_rq002`. Pontuação é removida ANTES de pad.
  Entrada `".-./"` vira `""` (filtrada por RQ-002 via sentinela).
- **`.str.*` falha em coluna `Null`-typed:** cast para `pl.Utf8` antes de
  `strip_chars`/`pad_start`. Sem cast, Polars lança erro de tipo em coluna
  totalmente nula.
- **`replace_strict(..., default=None)` falha se a coluna não tiver nulos:**
  usar `pl.when().then().otherwise()` para mapeamentos SUS em vez de
  `replace_strict`.
- **Tenant ContextVar:** herdada por tasks async via
  `contextvars.copy_context()`. Se criar threads manuais, repassar o contexto
  explicitamente.
- **Protocol + `@runtime_checkable`:** só adicionar a decorator quando
  precisa de `isinstance()` check. Custo em performance é desprezível mas
  expõe atributos não-públicos em `dir()`.

# Mapa de componentes Python

Este documento mostra os componentes do código Python, o que cada um guarda e por que alguns têm D
alto. Leia antes de decidir onde um módulo novo entra. As regras estão no
[ADR 0009](../adr/0009-componentes-e-fachadas.md), e o significado de Ca, Ce, I, A e D, em
[coupling.md](coupling.md). Os números de hoje estão na [tabela](coupling-table.md).

## Onde fica cada assunto

### `cnes_domain`

| Componente | Assunto |
|---|---|
| `kernel` | tipos básicos, validadores, tenant corrente e competência |
| `runtime` | perfil de execução, validação de config e tracer |
| `control_plane` | entidades, estados, comandos, consultas, erros, IDs e transições |
| `environment_gate` | permissão para executar no ambiente, cota de execução e o port do gate |
| `execution` | ports de execução e o status dela |
| `orchestration` | admissão e início de dispatch, plano, fan-in e retenção |
| `source_catalog` | fontes conhecidas e o layout de cada pipeline |
| `outbox` | entrega de eventos e o port do destino |
| `ports` | control plane, object store e serving; `repository.py` e `storage.py` são legado |
| `auth`, `public_leads` | certificado e refresh token; leads da página pública |
| `contracts`, `processing` | colunas dos DataFrames e transformação de linhas |
| `models`, `pipeline` | modelos de API, job e extração (produção só usa a resposta de health); circuit breaker |
| `billing.core`, `.inbox`, `.revocation` | direito de uso e cota; eventos da Stripe; revogação |

### `cnes_infra`

`control_plane` é o kit do DynamoDB, e `control_plane_store`, o adapter. `billing` tem oito
componentes. O motivo do corte e o sentido das dependências estão em
[coupling.md](coupling.md#cnes_infracontrol_plane-e-cnes_infracontrol_plane_store). Os outros
(`audit`, `auth`, `aws`, `executor`, `ingestion`, `object_store`, `observability`, `public_leads`)
são um adapter ou um grupo de adapters cada.

### Apps

- `central_api`: `http` guarda o que as rotas dividem (autenticação de agente e de admin, limite de
  requisições, erros). `routes`, `services`, `schemas`, `serving` e `auth` completam a API.
- `data_processor`: `sources.{cnes,sihd,bpa,sia}` tem tudo de uma fonte, inclusive o adapter do
  Parquet. `pipeline` tem só o que é comum às fontes. `orchestration` cuida de units e tentativas.
- `billing_worker` é só composição.

## Antes e depois

Medido em `develop@5e8b75737`, antes da reorganização, e no fim dela.

| Medida | Antes | Depois |
|---|---:|---:|
| Arestas de ciclo na baseline | 11 | 0 |
| Imports que entram num módulo interno de outro componente | 908 | 31 |
| Componentes com D definido | 35 | 52 |
| D médio de todos | 0,53 | 0,52 |
| Componentes estáveis (Ca maior ou igual a Ce, sem a composição dos apps) | 21 | 36 |
| D médio dos estáveis | 0,71 | 0,66 |

A segunda linha não inclui `cnes_contracts` nem os módulos soltos na raiz de `cnes_infra`. Os 31
que restam são as exceções da próxima seção.

**O D quase não mudou, e isso era esperado.** O ganho está nas duas primeiras linhas. O D dos
estáveis caiu porque alguns ports ficaram junto do assunto deles, não porque surgiu interface
nova: nenhum `Protocol` foi criado nesta reorganização.

## Exceções à fachada

- **`central_api.routes`**: cada módulo tem o seu `router`, e o nome colidiria numa fachada. Só a
  composição da API os importa, por contrato.
- **`dynamodb_keys` e `orchestration.mode_canary`**: três módulos isolados do canary os importam
  direto. Os cinco são executados fora do pacote; ver
  `tests/quality/test_product_frames_isolados.py`.
- **`cnes_contracts.manifests`**: precisa ser um namespace, sem `__init__.py`; ver
  `tests/production/infra/test_processing_origins.py`. Os quatro módulos dele são a API pública.
- **`cnes_infra.config` e `telemetry`**: ficam na raiz do pacote. Os scripts de `deploy/` leem
  `config` por esse caminho.
- **Raiz de `cnes_contracts`**: tem fachada, mas não contrato. Os adapters das fontes importam
  `dims` e `fatos` direto.
- **`cnes_domain.processing`**: sem fachada. Hoje nenhum código de produção o importa.

## Componentes com D acima de 0,71

Nenhum deles melhora com um `Protocol`: não há segunda implementação a trocar.

| Componente | Por que fica assim |
|---|---|
| `cnes_domain.kernel` | tipos, validadores e o tenant corrente, sem dependência; é a base de todos |
| `cnes_domain.control_plane` | vocabulário do sistema: entidades e enums. A interface dele é o `ControlPlanePort`, em `ports` |
| `cnes_domain.environment_gate` | regras puras do gate; o port fica junto, e as funções são maioria |
| `cnes_domain.runtime` | enums de perfil e validação de config |
| `cnes_domain.pipeline` | um circuit breaker, sem dependência |
| `cnes_contracts`, `cnes_contracts.manifests` | formatos de arquivo trocados entre processos |
| `cnes_infra` | config e telemetria, lidas na inicialização |
| `cnes_infra.control_plane` | formato gravado no DynamoDB: chaves e codec |
| `cnes_infra.billing.core` | formato gravado de billing: chaves, codec e cursor; também métricas e auditoria |
| `cnes_infra.billing.settings` | configuração lida do ambiente |
| `cnes_infra.executor`, `cnes_infra.object_store` | adapter concreto; o port está no domínio |
| `cnes_infra.observability` | formatador de log |
| `central_api.http` | funções comuns às rotas |
| `central_api.schemas`, `central_api.serving` | corpo de requisições e respostas; assinatura de URL |

## Fachadas grandes

Três fachadas exportam muitos nomes: `cnes_domain.billing.core` (102), `cnes_infra.billing.core`
(81) e `cnes_domain.control_plane` (69). Todos têm uso externo em produção. São vocabulário:
comandos, entidades, chaves. Dividir mais separaria tipos que mudam juntos. As outras fachadas
exportam no máximo 42 nomes, e a maioria, até 20.

## Como manter

1. Módulo novo entra no componente do assunto dele. Componente novo precisa de um contrato
   `fachada-*` no `.importlinter` e de uma linha em `_FACHADAS`, em
   `tests/quality/test_import_linter_gate.py`. O teste falha se faltar em
   `cnes_domain`, `cnes_infra`, `central_api` ou `data_processor`. Módulo novo em
   `cnes_domain.orchestration` ou `cnes_infra.control_plane` entra também na lista do contrato.
2. Exporte na fachada só o que outro componente usa em produção. Teste pode importar o módulo
   interno.
3. Ao dividir um módulo de domínio, meça de novo o score de mutação das duas partes e grave os
   dois pisos em `quality/baselines/mutmut.json`.
4. Regenere a tabela com o comando que está no topo dela.

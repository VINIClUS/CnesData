# Documentação do CnesData

Este é o índice da documentação. Ele parte da pergunta que você tem e diz qual página responde.
Use quando chegar ao projeto, quando não souber onde procurar ou para saber se um texto antigo
ainda vale.

## Para quem chega

Leia nesta ordem.

1. [README da raiz](../README.md): o que o projeto faz e quais são as peças.
2. [architecture.md](architecture.md): o sistema em um diagrama, o glossário e o caminho do dado.
3. [development.md](development.md): ferramentas, testes e comandos do dia a dia.
4. [run-saga.md](architecture/run-saga.md): o que acontece em uma run, do pedido à publicação.
5. [quality.md](quality.md): o que precisa passar antes do merge.
6. O `CLAUDE.md` do app ou pacote que você vai mudar, em `apps/<app>/` ou `packages/<pkg>/`.

As regras de código e de contribuição estão no [CLAUDE.md da raiz](../CLAUDE.md).

## Qual é a sua pergunta?

### Entender o sistema

| Pergunta | Onde está a resposta |
|---|---|
| O que é CNES, competência, run, unit, serving? | [Glossário](architecture.md#glossário) |
| Que caminho o dado faz do município até o dashboard? | [Fluxo de dados](architecture.md#fluxo-de-dados) |
| Como uma run falha e se recupera? | [run-saga.md](architecture/run-saga.md) |
| Que estados uma run, unit ou dispatch pode ter? | [run-states.md](architecture/run-states.md) |
| O que o agente lê no município e como resiste a falhas? | [edge-and-contracts.md](architecture/edge-and-contracts.md) |
| Que rotas a API tem? | [Rotas da API](architecture/edge-and-contracts.md#rotas-da-api) e [openapi.json](contracts/openapi.json) |
| Como a produção SUS é calculada e o que ela não prova? | [production.md](architecture/production.md) |
| Como um município fica isolado do outro? | [Multi-tenancy](architecture.md#multi-tenancy) e [ADR 0008](adr/0008-tenant-so-pela-credencial.md) |
| Por onde nome e CNS de profissional podem sair? | [ADR 0010](adr/0010-dado-pessoal-so-por-rota-autenticada.md) |
| Como funcionam cota, assinatura e revogação? | [billing-flow.md](architecture/billing-flow.md) |

### Entender por que é assim

| Pergunta | Onde está a resposta |
|---|---|
| Por que DynamoDB? | [ADR 0001](adr/0001-dynamodb-control-plane.md) |
| Por que Step Functions? | [ADR 0002](adr/0002-step-functions-orquestrador.md) |
| Por que a API fica em uma VPS? | [ADR 0003](adr/0003-api-vps-blue-green.md) |
| Por que não há perfil local? | [ADR 0004](adr/0004-fim-do-perfil-local.md) |
| Por que eventos passam por um outbox? | [ADR 0005](adr/0005-transactional-outbox.md) |
| Por que um repositório só? | [ADR 0006](adr/0006-monolito-modular-monorepo.md) |
| Por que Jenkins na entrega e Actions no CI? | [ADR 0007](adr/0007-jenkins-na-entrega.md) |
| Como registro uma decisão nova? | [adr/README.md](adr/README.md) |
| Como o projeto chegou até aqui? | [project-context.md](project-context.md) |

### Mudar o código

| Pergunta | Onde está a resposta |
|---|---|
| Como preparo o ambiente e rodo os testes? | [development.md](development.md) |
| Em que componente entra um módulo novo? | [components.md](architecture/components.md) |
| O que quebra se eu mudar este módulo? | [coupling.md](architecture/coupling.md) e [coupling-table.md](architecture/coupling-table.md) |
| Que processos dividem o mesmo item ou prefixo? | [runtime-coupling.md](architecture/runtime-coupling.md) |
| Um gate falhou. E agora? | [quality.md](quality.md) e [static-gates.md](quality/static-gates.md) |
| Quais regras sigo ao criar um port (interface do domínio que um adapter implementa)? | [coupling.md](architecture/coupling.md#cnes_domainports-a-fronteira-saudável) |
| Onde estão os modelos TLA+? | [formal-and-contracts.md](quality/formal-and-contracts.md#modelos-tla-do-control-plane) |
| Quando uso contrato, prova formal, mutação ou fuzz? | [formal-and-contracts.md](quality/formal-and-contracts.md) |
| Por que meu PR está bloqueado? | [governance.md](quality/governance.md) |
| Como meço desempenho? | [perf-testing.md](perf-testing.md) |
| O que vem a seguir? | [roadmap.md](roadmap.md) |

### Operar

| Pergunta | Onde está a resposta |
|---|---|
| Como uma versão chega à produção? | [release.md](runbooks/release.md) |
| Como volto atrás? | [rollback.md](runbooks/rollback.md) |
| Como instalo o agente no Windows? | [dumpagent-install-windows.md](runbooks/dumpagent-install-windows.md) |
| Como publico uma versão do agente? | [dumpagent-release.md](runbooks/dumpagent-release.md) |
| Como volto um agente para a versão anterior? | [dumpagent-rollback.md](runbooks/dumpagent-rollback.md#voltar-para-a-versão-go-anterior) |
| Como dou acesso ao dashboard a alguém? | [dashboard-membership-grant.md](runbooks/dashboard-membership-grant.md) |
| O certificado da API foi comprometido? | [roles-anywhere-incident.md](runbooks/roles-anywhere-incident.md) |
| A cobrança não bate com a Stripe? | [billing-reconciliation.md](runbooks/billing-reconciliation.md) |

## Referência

Para consultar um campo ou formato, não para ler do começo ao fim.

**Dicionários de dados** (consulte antes de escrever SQL ou dados de teste):

- [CNES Firebird](data-dictionary-firebird-bigquery.md): o banco local do município (`CNES.GDB`).
- [CNES DATASUS](data-dictionary-cnes.md): tabelas e domínios nacionais.
- [CNES DATASUS, arquivo PF](data-dictionary-datasus-pf.md): vínculos profissionais.
- [SIHD](data-dictionary-sihd-hospital.md): internações.
- [BPA-Mag](data-dictionary-bpa.md): produção ambulatorial, com o schema real do banco e o
  layout de exportação.
- [SIA](data-dictionary-sia.md): produção ambulatorial em DBF. Gerado por script.
- [Diagrama ER do CNES Firebird](schema/cnes_firebird_er_diagram.md).

**Contratos:**

- [openapi.json](contracts/openapi.json): a API, gerada do código.
- [OIDs do certificado do agente](contracts/agent-certificate-oids.md).
- [Raw do CNES local, schema 2](contracts/cnes-local-raw-v2.md): nome e tipo do estabelecimento.
- [Refresh token no DynamoDB](contracts/refresh-token-dynamodb.md).
- [Manifesto de atualização do agente](contracts/dumpagent-update-manifest.schema.json).
- `contracts/schemas/`: JSON Schemas dos contratos Python.
- [Ingestão raw da Phase 3](superpowers/specs/2026-09-06-cnesdata-phase3-raw-ingestion-contract.md):
  a regra em vigor para os dados brutos.

**Fixtures:** [Firebird](fixtures/firebird/README.md) e
[dados de referência](fixtures/reference-data/README.md). Os casos do data plane estão em
`fixtures/data-plane/`.

**Trabalho em paralelo:** [worktree-ownership.md](development/worktree-ownership.md) define quem
pode mudar cada caminho nas tarefas CND.

## Demais runbooks

Os mais usados estão em [Operar](#operar). Estes cobrem tarefas mais raras:

- **Agente:** [bucket de releases](runbooks/dumpagent-bucket-setup.md),
  [relógio das máquinas](runbooks/edge-ntp-setup.md) e [jobs raw](runbooks/raw-edge-jobs.md).
- **Infraestrutura:** [entradas do OpenTofu](runbooks/opentofu-prod-inputs.md),
  [gate de infraestrutura](runbooks/infrastructure-plan.md),
  [validação do runtime AWS](runbooks/aws-runtime-validation.md),
  [aceite de runtime](runbooks/runtime-acceptance.md),
  [emulador Floci e checks na AWS](runbooks/floci-and-aws-capability.md) e
  [CloudFront Free](runbooks/cloudfront-free.md).
- **Operação:** [restore trimestral](runbooks/quarterly-restore.md),
  [freeze de custo](runbooks/cost-freeze.md), [Athena](runbooks/athena-operator.md) e
  [IAM do seed demo](runbooks/demo-seed-iam.md).
- **Provas documentadas, ainda não executadas segundo o próprio texto:**
  [Object Lock](runbooks/object-lock-capability.md) e
  [Roles Anywhere](runbooks/roles-anywhere-evidence.md).

## Specs e planos

Ficam em `docs/superpowers/` e registram o que se decidiu em uma data. Se um deles divergir do
código ou de uma página viva, vale o código. Os superados têm um aviso no topo.

**Ainda são a referência do assunto:**

- [Topologia de produção](superpowers/specs/2026-08-29-cnesdata-production-deployment-design.md),
  com a emenda de ownership de 2026-11-07. Mudaram desde então: a entrega (hoje pelo Jenkins), o
  proxy da API (a spec diz Nginx; hoje é Caddy) e as identidades de canary (`mode_*`) e de fence,
  que [saíram do IaC](runbooks/opentofu-prod-inputs.md#remoção-do-iam-do-delivery-antigo-r4).
- [Ingestão raw](superpowers/specs/2026-09-06-cnesdata-phase3-raw-ingestion-contract.md).
- [Athena, alarmes e custo](superpowers/specs/2026-11-01-athena-observability-cost-amendment.md).
- [Chave ausente no S3](superpowers/specs/2026-11-01-s3-missing-object-amendment.md).

**Superados em parte** (o aviso de cada um diz o que ainda vale):

- [Data plane em Parquet](superpowers/specs/2026-08-16-parquet-data-plane-orchestration-design.md)
- [Billing com Stripe](superpowers/specs/2026-08-16-stripe-billing-entitlements-design.md)
- [Operação de produção](superpowers/specs/2026-08-29-cnesdata-production-operations-design.md)
- [IAM do Step Functions](superpowers/specs/2026-10-31-step-functions-iam-amendment.md)
- [Web estática](superpowers/specs/2026-10-31-static-web-composition-amendment.md)
- [Contrato da Phase A](superpowers/specs/2026-11-07-phase-a-contract-amendment.md)
- [Ownership externo](superpowers/specs/2026-11-07-prod-delivery-external-ownership-amendment.md)
- [Fechamento da infraestrutura](superpowers/specs/2026-11-05-prod-infra-closure-amendment.md)
- [Plano de entrega e operação][plano-entrega]

## Histórico

Leia para saber o que aconteceu, não como instrução.

- [Plano de infraestrutura de 2026-08-31][plano-infra]: declarado **imutável** pela emenda da web
  estática, por isso sem aviso no próprio arquivo. O que existe hoje está em
  `infra/opentofu/` e no [gate de infraestrutura](runbooks/infrastructure-plan.md).
- [Issues abertas e auditorias](superpowers/plans/2026-12-31-issues-e-auditorias-plan.md): **executado**;
  o que foi mergeado, o que mudou em relação ao plano e o que depende do dono.
- [Correção das issues de bug](superpowers/plans/2026-12-27-bug-issues-plan.md): **concluído**;
  #810 a #812 e #819 a #822, com o PR de cada uma e o que mudou em relação ao plano.
- [Plano do backlog](superpowers/plans/2026-10-25-backlog-execution-plan.md).
- Demais planos em `superpowers/plans/` e as specs de
  [execução do redesign](superpowers/specs/2026-08-23-cnesdata-redesign-execution-design.md),
  [Phase 2](superpowers/specs/2026-08-28-cnesdata-phase2-readiness-and-adapter-hardening-design.md),
  [provisionamento do processor](superpowers/specs/2026-10-31-processor-provisioning-amendment.md)
  e [fechamento do IAM](superpowers/specs/2026-11-01-step-functions-iam-closure.md).
- [production-readiness.md](production-readiness.md): evidências datadas da preparação para
  produção.
- [Auditoria do agente em 2026-09-20](edge-agent-audit-2026-09-20.md).
- Runbooks do legado: [cutover](runbooks/dumpagent-cutover.md) e
  [rollback](runbooks/dumpagent-rollback.md) do agente Python (menos a seção
  de volta à versão Go anterior, que vale),
  [atestado de aposentadoria](runbooks/legacy-retirement-attestation.md) e
  [aceite do cutover](runbooks/cutover-acceptance.md). Deste último, o aviso diz o que ainda vale.

[plano-infra]: superpowers/plans/2026-08-31-cnesdata-production-infrastructure-implementation-plan.md
[plano-entrega]: superpowers/plans/2026-08-31-cnesdata-production-delivery-and-operations-implementation-plan.md

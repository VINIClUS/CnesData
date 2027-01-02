# CnesData: arquitetura

O CnesData recolhe dados de saúde pública dos sistemas de um município, compara e reconcilia
esses dados e publica o resultado em um dashboard. Esta página dá a visão geral: as peças, os
termos, o caminho do dado, o isolamento entre municípios e o deploy. Leia antes de mexer em
qualquer app. Ela descreve o que está no código e na infraestrutura como código (IaC), não o
estado ao vivo da AWS ou da VPS.

| Para saber mais sobre | Leia |
|---|---|
| Agente de borda, BPA/SIA, rotas da API, fixtures | [edge-and-contracts.md](architecture/edge-and-contracts.md) |
| Estados da run, falhas e recuperação | [run-states.md](architecture/run-states.md) e [run-saga.md](architecture/run-saga.md) |
| Billing, acoplamento e decisões | [billing-flow.md](architecture/billing-flow.md), [components.md](architecture/components.md), [coupling.md](architecture/coupling.md), [runtime-coupling.md](architecture/runtime-coupling.md) e [ADRs](adr/README.md) |
| Testes, gates e proteção de branch | [quality.md](quality.md) e [governance.md](quality/governance.md) |
| Índice da documentação, prioridades e história | [README.md](README.md), [roadmap.md](roadmap.md) e [project-context.md](project-context.md) |

## O sistema em um diagrama

```mermaid
flowchart LR
  subgraph municipio["Município (on-prem)"]
    fontes["CNES, SIHD, BPA-Mag, SIA"] --> agente["dump_agent_go"]
  end
  subgraph vps["VPS"]
    api["central_api"]
  end
  subgraph aws["AWS"]
    s3[("S3: raw e serving")]
    ddb[("DynamoDB: control plane")]
    sfn["Step Functions"] --> proc["data_processor (ECS Fargate)"]
    web["web_dashboard (S3 + CloudFront)"]
    cognito["Cognito (login)"]
  end
  usuario["Usuário"] --> web
  agente -- "mTLS: jobs, Parquet, manifest" --> api
  api --> s3
  api --> ddb
  api -- "inicia a primeira wave" --> sfn
  proc --> s3
  proc --> ddb
  web -- "Bearer + X-Tenant-Id" --> api
  web -- "lê por URL assinada" --> s3
  web --> cognito
  api -- "billing" --> stripe["Stripe"]
```

| Peça | Papel |
|---|---|
| `apps/dump_agent_go` | roda junto das fontes, extrai Parquet e publica manifests |
| `apps/central_api` | FastAPI: jobs do agente, dashboard, device flow, certificados mTLS e billing |
| `apps/data_processor` | normaliza, reconcilia e publica os documentos de serving |
| `apps/web_dashboard` | SPA que mostra os documentos de serving |
| `apps/billing_worker` | CLI dos ciclos de billing do Stripe |
| `packages/` | contratos (`cnes_contracts`), domínio (`cnes_domain`) e adapters (`cnes_infra`) |

Só existe um perfil de execução, `PROFILE=aws` (`cnes_domain.runtime.profiles`): DynamoDB, S3, Step
Functions com ECS Fargate, e Cognito. O perfil `local` (SQLite e disco) foi aposentado. Desde o
MIG-014 (#280) também não há banco relacional, migrations, BigQuery nem Keycloak no runtime.
As regras de auditoria ficam em um serviço externo, fora deste repositório.

## Glossário

| Termo | O que é aqui |
|---|---|
| CNES | Cadastro Nacional de Estabelecimentos de Saúde: unidades, profissionais e vínculos |
| SIHD | sistema de internações hospitalares do SUS |
| AIH | Autorização de Internação Hospitalar, o documento de cada internação no SIHD |
| BPA | Boletim de Produção Ambulatorial: consolidado (BPA-C) ou individualizado (BPA-I) |
| SIA | Sistema de Informações Ambulatoriais do SUS, lido de arquivos DBF |
| competência | mês de referência do dado, no formato `YYYY-MM` |
| tenant | o município dono dos dados; por convenção, o código IBGE de seis dígitos |
| raw | o dado como saiu da fonte, em Parquet, antes de qualquer tratamento |
| manifest | JSON imutável que lista arquivos e seus hashes; o raw é `cnes_contracts.manifests.raw.RawManifest` |
| control plane | o estado do trabalho no DynamoDB: jobs, runs, units, versões e ponteiros |
| run | o processamento de um conjunto de dados em uma competência |
| unit | um passo do run: um normalize, o reconcile ou o materialize; uma task Fargate por tentativa |
| wave | as units prontas ao mesmo tempo, disparadas em uma execução do Step Functions |
| serving | os documentos JSON prontos para o dashboard, gravados no S3 |
| lease | posse que expira; a de job é renovada por heartbeat, a de unit dura 3600 s sem renovação |

Os dicionários de cada fonte são os `docs/data-dictionary-*.md`, listados no `CLAUDE.md` da raiz.

## Fluxo de dados

1. **Pedido:** um operador cria os jobs raw com `POST /api/v1/admin/raw-jobs/enqueue`; ver
   [raw-edge-jobs.md](runbooks/raw-edge-jobs.md).
2. **Extração:** o agente busca um job em `GET /api/v1/edge/jobs/next`, lê a fonte e grava um
   Parquet com SHA-256. O CNES pode mandar só as linhas alteradas; as outras fontes vão completas.
3. **Upload:** o agente envia o arquivo em `PUT /api/v1/edge/jobs/{job_id}/raw-object`, que o
   grava no S3 com o tenant na chave. O heartbeat mantém o lease durante o trabalho.
4. **Manifest:** `POST /api/v1/edge/raw-manifests` registra o que foi enviado e fecha o job.
5. **Plano:** se há um run à espera desse raw, o `central_api` o planeja em units e inicia a
   primeira wave (`apps/central_api/src/central_api/services/run_planning.py`).
6. **Processamento:** o Step Functions roda uma task do `data_processor` por unit. O caminho
   normal tem três waves: todos os normalize, depois o reconcile, depois o materialize. O código
   está em `pipeline/` e `sources/{bpa,sia,sihd}/` do app.
7. **Serving:** ao fim do materialize, a publicação grava a versão nova e move o ponteiro `current`, a menos
   que ele já esteja em uma run mais nova ([regra](architecture/run-saga.md#qual-run-fica-no-pointer)).
8. **Leitura:** o dashboard pede `GET /api/v1/dashboard/serving/{dataset_name}/{document_name}` e
   recebe a URL assinada do documento em `current`. Não há volta automática à versão anterior.
   Competências, execuções, fontes e vínculos vêm direto da API ([rotas](architecture/edge-and-contracts.md#dashboard-e-serviços)).

Três pontos que o código deixa menos óbvios:

- **Quem cria o run.** `RunAuthorizationService.authorize_and_create` cria e autoriza o run, mas
  neste repositório só os testes o chamam. O manifest aceito apenas acorda runs que já existem.
- **Quem avança as waves.** A segunda e a terceira dependem do modo `recover-once`, porque a
  execução anterior ainda consta como ativa enquanto sua última task termina. A IaC só o agenda, a
  cada 30 minutos, com `scheduler_recovery_task_definition_arn` definido. No apply de 2026-12-14 ele
  estava nulo ([runbook](runbooks/opentofu-prod-inputs.md)); sem agenda, o run para depois da
  primeira wave. A última unit publica o resultado ela mesma.
- **CNES nacional.** O contrato raw do DATASUS existe (`sources/cnes/normalize_nacional.py`) e é
  reconciliado com o local em `reconcile_cnes`. O serviço que o ingere, `NationalIngestionService`,
  ainda não tem chamador de produção neste repositório.

## Multi-tenancy

O tenant vem só da credencial. Header, corpo ou path sozinhos nunca o definem. Em três rotas o
`tenant_id` do corpo escolhe o tenant: o enqueue administrativo (com `X-Admin-Token`), a criação de
tenant no billing (após conferir o dono da conta) e a ativação do agente (após conferir membership).

- **Dashboard:** o usuário manda o Bearer do Cognito e escolhe o tenant em `X-Tenant-Id`.
  `AuthMiddleware` (`central_api/middleware.py`) relê a membership do usuário naquele tenant e só
  então chama `set_tenant_id()`. No billing, o dono da conta dispensa o header, exceto para
  transferi-la; se ele vem, `get_authorized_tenant` confere a membership, sem `set_tenant_id()`.
- **Agente:** o tenant está em uma extensão do certificado mTLS. `require_agent_cert`
  (`central_api/http/agent_auth.py`) a lê e chama `set_tenant_id()`.
- **Registro do agente:** o tenant vem da autorização feita pelo usuário no device flow.

`cnes_domain.kernel.set_tenant_id()` grava um `ContextVar`, por requisição. Dependência síncrona
do FastAPI roda em outra thread, e o valor gravado nela não chega ao endpoint. Para usá-lo lá,
defina-o em código `async`; as rotas do agente usam `identity.tenant_id`, que a dependência devolve.

Dado de tenant sempre leva o tenant na chave: partição `TENANT#<tenant codificado>` no DynamoDB e
prefixo no S3. Registros da plataforma ficam em partições globais: outbox, leads públicos, gate de
ambiente e parte do billing.

## Observabilidade

- **Logs:** pares `key=value` pelo `logging` padrão; JSON em stdout na política de produção.
- **Tracing:** com `OTEL_EXPORTER_OTLP_ENDPOINT`, `cnes_infra.telemetry.init_telemetry` exporta
  spans (não métricas) se houver o extra `cnes-infra[otel]`. As imagens atuais de `central_api` e
  `data_processor` não o instalam: nelas, só sai o aviso `otel_not_installed`.
- **Métricas:** as de billing saem em EMF, o formato de log que o CloudWatch lê como métrica. Exigem
  `BILLING_METRICS_ENVIRONMENT`.
- **Saúde:** `GET /api/v1/system/health` diz se o processo responde; `GET /health/ready` diz se ele
  alcança a AWS com credencial válida.

## Deploy target

Não é Kubernetes. O sistema roda em três lugares:

- **AWS (EPIC #94):** frontend, processamento, control plane, objetos e login. A infraestrutura
  está em `infra/opentofu/env/prod`; cada release muda uma única entrada, o `image_digest` do
  `data_processor`.
- **VPS:** só a API, em Docker Compose blue/green (duas cores; a nova assume depois de subir), com
  credencial AWS temporária por Roles Anywhere. O compose é `deploy/api/compose.yaml`, levado
  dentro do bundle assinado da promoção. O stack de desenvolvimento da VPS foi aposentado em
  2026-12-06; os hostnames `dev.*`, `api.dev.*` e `storage.dev.*` respondem 410.
- **Município:** o `dump_agent_go`, como serviço do Windows. No Linux, só em primeiro plano por ora.

O deploy é feito só pelo Jenkins desde 2026-12-16 (primeira tag `prod/2026-12-16.1`); o caminho pelo
GitHub Actions saiu na Fase 6 do #691. A lógica fica em `deploy/ci/*.sh` e em módulos Python de
`deploy/`; os Jenkinsfiles só ordenam os passos. "Tree" é o hash do conteúdo do repositório no git.

1. **Build (`develop`, `Jenkinsfile`):** uma release por tree, nunca reconstruída. Gera imagens de
   `central_api` e `data_processor` e o dashboard testado, passa o Trivy por digest e, por último,
   publica `release:tree-<tree>` no GHCR, com os três digests em `release.json`.
2. **Release para o `main`:** um PR com um commit que tem a tree do `develop` e o `main` como pai. O
   `main` nunca constrói: a promoção resolve `release:tree-<tree do HEAD>`.
3. **Promote (`main`, `Jenkinsfile.promote`):**
   - `tofu plan` com o `image_digest`, guarda do plano e aprovação humana;
   - cópia do processor para o ECR e `tofu apply` do plano salvo;
   - dashboard publicado no S3 e cache do CloudFront invalidado;
   - bundle `promotion:<id>` (release, compose e config da API) assinado com cosign;
   - deploy por SSH, em um comando forçado do host que troca a cor da API;
   - smoke da API e da release, e tag `prod/AAAA-MM-DD.N` no HEAD do `main`; só se a tree da
     release difere da do HEAD, como no rollback, a tag vai no commit do build.
4. **Rollback:** o mesmo promote com `RELEASE_TREE=prod/AAAA-MM-DD.N` (ou a tree de 40 dígitos
   hexadecimais): digests da release antiga com o código atual do `main`.

Se um passo falha depois do `apply`, o pipeline tenta voltar o dashboard, e volta a API se o deploy
dela já tinha concluído. O `apply` não é desfeito, e uma falha só na tag não reverte nada.
Procedimentos: [release.md](runbooks/release.md) e [rollback.md](runbooks/rollback.md).

**Binário do agente.** Sai pelo job Jenkins `cnesdata-edge/dumpagent` (`Jenkinsfile.dumpagent`). O
registro canônico de versões são os GitHub Releases (tag `dumpagent-go-v*`); o download principal é
o Cloudflare R2 (`releases.cnesdata.com.br`), com o GitHub como reserva. Canais `stable` e `rc`,
corte e rollback estão em [dumpagent-release.md](runbooks/dumpagent-release.md); o contrato do
manifesto de atualização, em
[dumpagent-update-manifest.schema.json](contracts/dumpagent-update-manifest.schema.json). O agente
ainda não se atualiza sozinho; a instalação é manual
([dumpagent-install-windows.md](runbooks/dumpagent-install-windows.md)).

## Dashboard e ambiente local

`apps/web_dashboard` é uma SPA em Bun, React e TypeScript: login pelo Cognito, `/activate` para
aprovar agentes, páginas lidas do serving, três temas e limite de tamanho por chunk no CI.

Não há como subir a stack completa localmente. O `docker-compose.yml` só tem profiles de teste:
`aws-test` e `floci` (emuladores AWS) e `perf`. Há Dockerfile em
`central_api`, `data_processor` e `web_dashboard`. Ver [development.md](development.md).

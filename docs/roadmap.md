# CnesData — Roadmap

> Fonte única da verdade sobre prioridades. Atualizar ao fechar/abrir escopo.
> Contexto narrativo em `docs/project-context.md`; arquitetura em
> `docs/architecture.md`.

## Now (implementado / útil)

| Item | Estado | Evidência |
|---|---|---|
| CNES local via Firebird | Ativo | `dump_agent_go/internal/extractor` + `pipeline/normalize_cnes_local.py` |
| CNES nacional via contrato raw DATASUS | Ativo | `data_processor/pipeline/normalize_cnes_nacional.py` + `reconcile_cnes` |
| SIHD hospitalar | Ativo | `dump_agent_go/internal/extractor` + `data_processor/sources/sihd/` |
| BPA (Boletim Produção Ambulatorial) | Ativo | `dump_agent_go.internal.extractor.ExtractBPA` + `data_processor/sources/bpa/` |
| SIA (Sistema Info Ambulatorial) | Ativo | `dump_agent_go.internal.extractor.ExtractSIA` + `data_processor/sources/sia/` |
| Runtime `local`/`aws` (MIG-014) | Código concluído | SQLite/filesystem e DynamoDB/S3/Step Functions/Cognito; sem banco relacional, BigQuery ou Keycloak |
| Multi-tenant (tenant da credencial + memberships) | Pronto, piloto PE/SP | `cnes_domain.tenant` + `central_api.middleware` + `auth/aws_oidc.py` |
| Perf test pipeline (5 tiers) | Pronto | `tests/perf/{micro,macro,stress,soak,spike}/` + nightly workflow |
| CI com gates triplos (Python packages 100% branch, apps 90% line; Go agent 65% filtered) | Pronto | `.github/workflows/ci.yml` + `.github/workflows/dump-agent-go.yml` |
| Web dashboard | Ativo | `apps/web_dashboard/` (Bun+React+OIDC), `/activate` (device flow), páginas de serving pointer-only, acesso por memberships (`docs/runbooks/dashboard-membership-grant.md`) |
| Edge agent zero-trust | Ativo | `dumpagent register`, mTLS default, `/provision/cert/rotate`, DPAPI secrets |
| Edge agent resiliência | Ativo | bbolt outbox, circuit breaker, jittered backoff, `dumpagent diagnose` |
| Delta + integridade | Ativo | `_op` delta Parquet, `delta.db`, SHA-256 no manifest raw, HMAC audit JSONL |
| Distribuição do edge agent (GitHub Releases + R2) | Ativo | `.github/workflows/dump-agent-go-release.yml`, `docs/contracts/dumpagent-update-manifest.schema.json`, `docs/runbooks/dumpagent-release.md` |

## Next (backlog ativo, atualizado em 2026-12-06)

Ordem de execução e auditorias em
`docs/superpowers/plans/2026-10-25-backlog-execution-plan.md`. O runtime AWS já
está integrado; infraestrutura parcial em código não significa promoção AWS concluída.

| Item | Prioridade | Bloqueio / Pré-req |
|---|---|---|
| Corrida entre execução e bind do dispatch (#413) | Alta | [^b413] |
| Evidências MIG-012/013 (#278/#279, concluídas) | Aceitas | [^bmig] |
| Identidade e descoberta AWS (#398/#381/#410) | Alta | [^bidentidade] |
| Outbox e workers isolados (#374/#375) | Alta | [^bworkers] |
| Promoção AWS (#365 fechada; Tasks 3, 4, 8, 10 e 11 do delivery) | Alta | [^binfra] |
| Cutover final (#280/#281) | Código concluído; prod pendente da #473 | [^bcutover] |
| PEN IANA dos certificados (#60, concluída) | Implementado | [^bpen] |
| Rules service externo | Média | Repo separado; consome os documentos de serving |
| HR PIS->CPF cross-walking | Média | Reativar/reescrever fluxo em monorepo |
| Esus PEC | Alta | Acesso ao DB municipal varia; negociação política |
| Automated DATASUS submission check | Baixa | Alertar quando competência local > nacional por mais de 2 meses |
| Web dashboard v1.2 | Média | Faturamento+regressão e drill estabelecimento sobre serving; UI de memberships |
| Billing e entitlements (#95, concluída) | Implementado | [^bbilling] |
| Perfil AWS (#94, concluída) | Implementado | [^baws] |
| PII em logs (CPF/nome/PIS em WARNING) | Baixa | `transformer.py` já loga só contagens e `hr_client.py` saiu no MIG-014; falta auditar os demais logs |
| Update check + self-update no edge agent | Média | Contrato de manifesto já publicado (distribuição acima); falta `internal/updater` no dumpagent, fix do bug `AGENT_VERSION` sempre `dev` (`internal/apiclient/adapter.go`), e assinatura de código para AV estrito |
| Rebase de trabalho ativo | Em execução | [^brebase] |

[^b413]: Regressão determinística, auditoria dos testes e correção antes de avançar o runtime

[^bmig]: Listagem não root de 2026-10-25 publicada e auditada; write-fence/snapshots atestados, sem
    antecipar remoção do legado

[^bidentidade]: Capability checks reais; Cognito Essentials/managed login v2; memberships e sessão
    sem tenant selecionado

[^bworkers]: Cursor/CAS antes de separar unit/recovery/audit; gate de runtime #377

[^binfra]: #365 fechada em 2026-11-05 com código e gates em `develop`, sem `apply`. O que depende de
    produção passou às Tasks 3, 4, 8, 10 e 11 do plano delivery, com gate fechado (closure amendment de
    2026-11-05). Custos até USD 8/produto e freeze
    na previsão agregada USD 15

[^bcutover]: MIG-014 removeu o PostgreSQL e suas migrations, o storage legado de objetos, BigQuery e
    Keycloak do código, do CI, do compose local e do stack dev da VPS (aposentado em 2026-12-06; `dev.*`, `api.dev.*` e
    `storage.dev.*` respondem 410). A prod da VPS segue na imagem legada `main-bd6b730e` até o
    delivery #473 trocar a API; o passo final está no checklist do #280. O cutover está no
    `develop`; chega ao `main` num release posterior ao S30 (#625)

[^bpen]: PEN 67386 nos OIDs dos certificados de agente, contrato em
    `docs/contracts/agent-certificate-oids.md`. Certificados 99999 deixam de valer no deploy;
    cada agente se registra de novo pelo procedimento do contrato. A emissão em produção segue
    presa à promoção AWS e ao plano delivery

[^bbilling]: Manter `BILLING_MODE=disabled` neste rollout; ativação comercial exige seus próprios
    pré-requisitos

[^baws]: Runtime/gate integrados; promoção de produção pertence ao plano delivery; ver
    [readiness](production-readiness.md).

[^brebase]: Base `develop`; reaproveitar branches antigas somente quando ligadas a issues/PRs
    pendentes, preservando os demais worktrees

## Later (conceitual)

| Item | Motivação |
|---|---|
| Team-level audit | Audit de equipes ESF/EAP/ESB; bloqueado por gap de formato INE (FB 10 chars vs nacional 18) |
| Fontes DATASUS adicionais | SIGTAP e outros módulos |
| Integração Pro-Saúde / CNES-WEB | Validação em tempo real de envios ao DATASUS |

## Removido definitivamente

| Item | Razão |
|---|---|
| CLI monolítico `src/main.py` | Substituído por apps distribuídos edge + central + processor |
| `pipeline/orchestrator.py` | Substituído por jobs raw e workers stateless |
| PostgreSQL Gold e migrations, `landing.extractions`, storage legado de objetos | MIG-014: control plane SQLite/DynamoDB e object store filesystem/S3 |
| CNES nacional via BigQuery | MIG-014: contrato raw DATASUS |
| Keycloak (JWKS) | MIG-014: Cognito no aws, login local no local |
| Pedidos de acesso, `/dashboard/tenants`, status/execuções de agentes, audit log SQL, QueryCounter/N+1 | MIG-014: sem equivalente alvo; acesso por memberships e log estruturado |
| Camada interna de regras RQ-002 a RQ-011 | Movida para serviço externo |
| Excel/CSV exporters (`csv_exporter`, `report_generator`) | Obsoleto com rules service/dashboard |

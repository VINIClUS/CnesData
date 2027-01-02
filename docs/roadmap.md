# CnesData — Roadmap

> Fonte única da verdade sobre prioridades. Atualizar ao fechar/abrir escopo.
> Contexto narrativo em `docs/project-context.md`; arquitetura em
> `docs/architecture.md`.

## Now (implementado / útil)

| Item | Estado | Evidência |
|---|---|---|
| CNES local via Firebird | Ativo | `dump_agent_go/internal/extractor` + `data_processor/sources/cnes/normalize_local.py` |
| CNES nacional via contrato raw DATASUS | Código pronto; ingestão não ligada | `data_processor/sources/cnes/normalize_nacional.py` + `reconcile_cnes`; `NationalIngestionService` sem chamador de produção |
| SIHD hospitalar | Ativo | `dump_agent_go/internal/extractor` + `data_processor/sources/sihd/` |
| BPA (Boletim Produção Ambulatorial) | Ativo | `dump_agent_go.internal.extractor.ExtractBPA` + `data_processor/sources/bpa/` |
| SIA (Sistema Info Ambulatorial) | Ativo | `dump_agent_go.internal.extractor.ExtractSIA` + `data_processor/sources/sia/` |
| Runtime `aws` (MIG-014) | Código concluído; perfil `local` aposentado | DynamoDB/S3/Step Functions/Cognito; sem banco relacional, BigQuery, Keycloak ou SQLite/filesystem |
| Multi-tenant (tenant da credencial + memberships) | Pronto, piloto Presidente Epitácio/SP | `cnes_domain.kernel.tenant` + `central_api.middleware` + `auth/aws_oidc.py` |
| Perf test pipeline (5 tiers) | Parcial | Só `tests/perf/micro/` tem testes; `stress/`, `soak/` e `spike/` têm só o harness, `macro/` está vazio e nenhum workflow roda `tests/perf` ([guia](perf-testing.md)) |
| CI com gates triplos (Python packages 100% branch, apps 90% line; Go agent 65% filtered) | Python pronto; Go 65% fora do PR | `ci.yml` (no Go: lint, vet, build e testes, sem cobertura); 65% no release do Jenkins (`deploy/ci/dumpagent.sh`); `dump-agent-go-extended.yml` só manual |
| Web dashboard | Ativo | `apps/web_dashboard/` (Bun+React+OIDC), `/activate` (device flow), páginas de serving pointer-only, acesso por memberships (`docs/runbooks/dashboard-membership-grant.md`) |
| Edge agent zero-trust | Ativo | `dumpagent register`, mTLS default, `/provision/cert/rotate`, DPAPI secrets |
| Edge agent resiliência | Ativo | bbolt outbox, jittered backoff, `dumpagent diagnose`; circuit breaker nas chamadas raw ao `central_api` |
| Delta + integridade | Ativo | `_op` delta Parquet, `delta.db`, SHA-256 no manifest raw; HMAC audit JSONL do ciclo raw |
| Distribuição do edge agent (GitHub Releases + R2) | Ativo | `Jenkinsfile.dumpagent`, `deploy/ci/dumpagent.sh`, `docs/contracts/dumpagent-update-manifest.schema.json`, `docs/runbooks/dumpagent-release.md` |

## Next (backlog ativo, atualizado em 2027-01-01)

Ordem de execução e auditorias em
`docs/superpowers/plans/2026-10-25-backlog-execution-plan.md`. A primeira promoção de
produção pelo Jenkins foi em 2026-12-16 ([readiness](production-readiness.md)). Estados das issues
conferidos no GitHub em 2027-01-01. As pendências pós-cutover estão na #725.
Antes de instalar o primeiro agente: #891 e #892 (fila de envio) e #855 (validação em Windows real).
Decisões abertas em 2027-01-01: #846, #865, #866, #875 e #884.

| Item | Prioridade | Bloqueio / Pré-req |
|---|---|---|
| Corrida entre execução e bind do dispatch (#413, concluída) | Implementado | [^b413] |
| Evidências MIG-012/013 (#278/#279, concluídas) | Aceitas | [^bmig] |
| Identidade e descoberta AWS (#398/#381/#410, concluídas) | Implementado | [^bidentidade] |
| Outbox e workers isolados (#374/#375, concluídas) | Implementado | [^bworkers] |
| Promoção AWS pelo Jenkins (#691, concluída) | Em produção desde 2026-12-16 | [^binfra] |
| Cutover final (#280/#281, concluídas) | Concluído, incluindo o legado da VPS | [^bcutover] |
| PEN IANA dos certificados (#60, concluída) | Implementado | [^bpen] |
| Rules service externo | Média | Repo separado; consome os documentos de serving |
| HR PIS->CPF cross-walking | Média | Reativar/reescrever fluxo em monorepo |
| Esus PEC | Alta | Acesso ao DB municipal varia; negociação política |
| Automated DATASUS submission check | Baixa | Alertar quando competência local > nacional por mais de 2 meses |
| Web dashboard v1.2 | Média | Faturamento+regressão e drill estabelecimento sobre serving; UI de memberships |
| Billing e entitlements (#95, concluída) | Implementado | [^bbilling] |
| Perfil AWS (#94, concluída) | Implementado | [^baws] |
| PII em logs (CPF/nome/PIS em WARNING) | Baixa | `transformer.py` já loga só contagens e `hr_client.py` saiu no MIG-014; falta auditar os demais logs |
| Update check + self-update no edge agent | Média | Contrato de manifesto já publicado (distribuição acima); falta `internal/updater` no dumpagent e assinatura de código para AV estrito |
| Rebase de trabalho ativo | Em execução | [^brebase] |

[^b413]: Regressão determinística e correção; issue fechada em 2026-10-25

[^bmig]: Listagem não root de 2026-10-25 publicada e auditada; write-fence/snapshots atestados, sem
    antecipar remoção do legado

[^bidentidade]: Escopo: capability checks reais; Cognito Essentials/managed login v2; memberships e
    sessão sem tenant selecionado

[^bworkers]: Escopo: cursor/CAS e entrypoints separados de unit/recovery/audit; gate de runtime
    #377, também concluído

[^binfra]: Build por tree no `develop`, release por tree no `main` e promote com aprovação no
    Jenkins (`docs/runbooks/release.md`); primeira promoção e ensaio de rollback em 2026-12-16.
    Custos até USD 8/produto e freeze na previsão agregada USD 15

[^bcutover]: MIG-014 removeu o PostgreSQL e suas migrations, o storage legado de objetos, BigQuery e
    Keycloak do código, do CI, do compose local e do stack dev da VPS (aposentado em 2026-12-06;
    `dev.*`, `api.dev.*` e `storage.dev.*` respondem 410). O cutover está no `main`, e a API de prod
    é promovida pelo Jenkins desde 2026-12-16. Segundo o registro da #280, os contêineres legados da
    VPS e o passo final de prod saíram em 2026-12-17 (Fase 6 do #691)

[^bpen]: PEN 67386 nos OIDs dos certificados de agente, contrato em
    `docs/contracts/agent-certificate-oids.md`. Certificados 99999 deixam de valer no deploy;
    cada agente se registra de novo pelo procedimento do contrato. Segundo o registro da #280, em
    2026-12-17 a API de prod passou a ter a CA dos agentes e não havia agente instalado

[^bbilling]: Manter `BILLING_MODE=disabled` neste rollout; ativação comercial exige seus próprios
    pré-requisitos

[^baws]: Runtime/gate integrados; promoção de produção pelo Jenkins; ver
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
| PostgreSQL Gold e migrations, `landing.extractions`, storage legado de objetos | MIG-014: control plane DynamoDB e object store S3 |
| CNES nacional via BigQuery | MIG-014: contrato raw DATASUS |
| Keycloak (JWKS) | MIG-014: Cognito |
| Pedidos de acesso em SQL, `/dashboard/tenants`, status/execuções de agentes, audit log SQL, QueryCounter/N+1 | MIG-014: acesso por memberships e log estruturado; os pedidos voltaram no DynamoDB (#904) |
| Camada interna de regras RQ-002 a RQ-011 | Movida para serviço externo |
| Excel/CSV exporters (`csv_exporter`, `report_generator`) | Obsoleto com rules service/dashboard |

# ADR 0007: Jenkins na entrega, CI no GitHub Actions

Registra onde roda cada etapa entre o pull request e a produção. Leia antes de criar workflow,
mexer nos `Jenkinsfile*` ou mudar a forma de publicar uma release.

## Status e data

Aceita. Decisão de 2026-12-14
([#691](https://github.com/VINIClUS/CnesData/issues/691): "Decisão do dono em 2026-12-14").
Em uso desde 2026-12-16, segundo a [arquitetura](../architecture.md). Os pipelines vieram no PR
[#692](https://github.com/VINIClUS/CnesData/pull/692) e o delivery antigo no GitHub Actions saiu
no PR [#706](https://github.com/VINIClUS/CnesData/pull/706).

## Contexto

CI (integração contínua) são os testes e verificações de cada PR. Entrega é o que vem depois:
construir as imagens, promover para produção e publicar o agente Go que roda no município.

Antes, a entrega também rodava em workflows do GitHub Actions, com runners self-hosted (máquinas
próprias que executam os jobs). Esses runners foram aposentados em 2026-12-14.

## Decisão

- O Jenkins constrói as imagens no `develop` ([`Jenkinsfile`](../../Jenkinsfile)).
- O Jenkins promove no `main`, com aprovação
  ([`Jenkinsfile.promote`](../../Jenkinsfile.promote)).
- O Jenkins publica o `dump_agent_go`
  ([`Jenkinsfile.dumpagent`](../../Jenkinsfile.dumpagent)).
- CI de PR e jobs agendados continuam no GitHub Actions, só em runners hospedados pelo GitHub.

```mermaid
flowchart LR
    PR[PR] --> CI[GitHub Actions: CI]
    CI --> DEV[develop]
    DEV --> BUILD[Jenkins: build]
    BUILD --> TREE[release:tree]
    TREE --> REL[PR para main]
    REL --> PROMOTE["Jenkins: plan, aprovação, apply, deploy, smoke, tag"]
```

## Motivo (inferido, não registrado)

O #691 registra a decisão e o escopo, mas não a justificativa. A mesma issue lista o fim dos
runners self-hosted e pede que este repo deixe de conhecer os repositórios de infra e o host.
O PR [#711](https://github.com/VINIClUS/CnesData/pull/711) criou a guarda contra esse
acoplamento. A ligação com separar do CI de PR as credenciais e o acesso ao host de produção é
leitura nossa: a issue não a menciona. Não achamos comparação do Jenkins com outras ferramentas.

## Consequências

### Boas

- Há uma release por git tree (a identidade do conteúdo de um commit). O job de build
  ([`Jenkinsfile`](../../Jenkinsfile) e [`build.sh`](../../deploy/ci/build.sh)) não reconstrói
  tree já publicada.
- O `main` nunca reconstrói as imagens: a promoção usa a release da tree e falha se ela não
  existir ([runbook de release](../runbooks/release.md)).
- O passo `input`, que pede a aprovação, mostra antes os digests (impressões do conteúdo) do
  que vai subir.
- A lógica fica em `deploy/ci/*.sh` e em módulos Python, testados em `tests/deploy/`. Os
  Jenkinsfiles só ordenam os passos.
- O rollback completo é o mesmo promote com o parâmetro `RELEASE_TREE`. Há também como voltar
  só a API ([runbook de rollback](../runbooks/rollback.md)).
- O pacote de promoção é assinado antes do deploy (`cmd_sign` em
  [`promote.sh`](../../deploy/ci/promote.sh)).
- Todos os `runs-on` em `.github/workflows` apontam para runners hospedados.

### Ruins

- São dois sistemas para operar. O próprio Jenkins fica fora deste repo: aqui só estão os
  Jenkinsfiles e os scripts.
- A guarda contra a volta de runner self-hosted é parcial.
  `tests/production/infra/test_cost_manifest.py` varre todos os `.github/workflows/*.yml`, mas
  aceita a forma `[self-hosted, ...]` e, num PR, só roda quando muda um caminho listado em
  `infra-native.yml` (dos workflows, só o próprio `infra-native.yml` está na lista). Outros
  testes cobrem workflows específicos, por exemplo: `tests/scripts/test_ci_billing.py`,
  `test_ci_opentofu_runner.py`, `test_ci_aws_runtime.py`, `test_ci_floci.py` e
  `tests/production/infra/test_athena_delivery_contracts.py`. Também não achamos guarda global
  contra deploy no Actions.
- Os estágios pesados disputam o lock `vps-ci-slot`: um job pesado por vez no host.
- Os Jenkinsfiles não declaram gatilho: o que dispara os jobs não está neste repo.
- Segundo o [runbook](../runbooks/release.md), o disparo é por polling (o Jenkins consulta o
  repositório de tempos em tempos). Se um build da promoção falha antes do checkout, o polling
  para de ver mudanças e o próximo precisa ser disparado à mão.
- Falha do `tofu apply` ao último smoke tenta voltar o dashboard, e a API só se o deploy já
  tinha terminado. O `apply` não é desfeito. Falha ao criar a tag não desfaz nada.

## Fontes

- Issue [#691](https://github.com/VINIClUS/CnesData/issues/691).
- PRs [#692](https://github.com/VINIClUS/CnesData/pull/692),
  [#706](https://github.com/VINIClUS/CnesData/pull/706) e
  [#711](https://github.com/VINIClUS/CnesData/pull/711).
- [Arquitetura, alvo de deploy](../architecture.md#deploy-target).
- [Runbook de release](../runbooks/release.md) e
  [runbook de rollback](../runbooks/rollback.md).

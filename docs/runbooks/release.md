# Release: build por tree e promoção para produção (Jenkins)

CD de produção do CnesData. A primeira promoção por este fluxo foi em 2026-12-16
(`prod/2026-12-16.1`); o ensaio de rollback (N+1, N, N+1) rodou no mesmo dia. Rollback em
[rollback.md](rollback.md). Arquitetura em `docs/architecture.md#deploy-target`.

Ordem de uma entrega: build no `develop`, release por tree para o `main`, promote no `main`.

| Job | Branch | Arquivo | Agente | Credenciais |
|---|---|---|---|---|
| `cnesdata-build/build` | `develop` | `Jenkinsfile` | `linux-build` | `ghcr-push` |
| `cnesdata-prod/promote` | `main` | `Jenkinsfile.promote` | `linux-prod` | AWS (Roles Anywhere), `ghcr-push`, cosign, SSH de deploy, token da tag |
| `cnesdata-edge/dumpagent` | `main` | `Jenkinsfile.dumpagent` | `linux-prod` | R2, token do GitHub Release |

Isolamento entre os agentes:
- Só o `linux-build` monta o socket do buildkitd.
- Todo step `sh` passa por `runSh`. Antes do comando, ele:
  - aborta se `WORKSPACE_TMP` não estiver definido;
  - exporta `HOME="$WORKSPACE_TMP/home"`;
  - dá `chmod -R u+w` no HOME, porque o modcache do Go é read-only, e o recria vazio;
  - define `GOMODCACHE`, `GOCACHE`, `GOLANGCI_LINT_CACHE`, `UV_CACHE_DIR` e
    `TRIVY_CACHE_DIR` em `${WORKSPACE_TMP%/*}/<ferramenta>`, fora do HOME, quando o agente não
    os definiu.
- Portanto, nada do HOME (`git config` global, `~/.ssh`, `~/.aws`, `~/.docker`) passa de um
  step para outro.
- Passam de um step para outro, por desenho:
  - o workspace (`out/`, `.venv`, `.git`);
  - os caches acima;
  - o `DOCKER_CONFIG` em `${WORKSPACE}@tmp/docker-config`, com os tokens do GHCR e do ECR, até
    o `post` do job ou do stage apagá-lo.
- As credenciais do `withCredentials` valem só dentro do bloco.
- Os stages pesados seguram o lock global `vps-ci-slot`, um job pesado por vez no host:
  - build: imagens, dist e Trivy;
  - dumpagent: gate Go e cross-compile;
  - promote: o `plan` num lock, e do `apply` ao `smoke-release` (com os rollbacks) em outro.
- O `input` do promote não segura nenhum lock.
- No promote, `cnesdata-production` é sempre o lock de fora e `vps-ci-slot` o de dentro.

Os Jenkinsfiles só ordenam passos. A lógica fica em `deploy/ci/build.sh`,
`deploy/ci/promote.sh` e nos módulos Python de `deploy/`, todos testados em `tests/deploy/`.

## Build (`develop`)

Disparado por polling a cada push no `develop`. Uma release por git tree
(`git rev-parse HEAD^{tree}`):

1. `build.sh state`: se `ghcr.io/viniclus/cnesdata/release:tree-<tree>` já existe, o build
   termina sem fazer nada. Só um 404 claro do registry conta como ausente; qualquer outro erro
   falha o build.
2. `central_api` (target `production`) e `data_processor` com `buildctl`, `attest:sbom` e
   `attest:provenance=mode=max`, `OS_PATCH_LEVEL=<data>-jenkins-<build>`. Push por digest; a
   tag `tree-<tree>` é só transporte.
3. Dashboard: `buildctl --opt target=dist-build` só para o cache, depois `buildctl --opt
   target=dist` em `apps/web_dashboard/Dockerfile`, para o vite não rodar junto com o pull da
   imagem playwright no buildkitd de 1 GiB. O stage `dist`
   copia do `dist-test`, que roda `tests/deploy/test_dashboard_dist.py -k test_dist_` sobre o
   build de produção. Sem teste verde não há dist. O `dist.tar` vira o artefato OCI
   `dashboard-dist:tree-<tree>`. O `dist-build` fixa em `ENV` os `VITE_OIDC_*` públicos do
   Cognito de `env/prod` (o build não tem credencial AWS); o oráculo exige os quatro no
   formato do módulo `cognito`.
4. `trivy image` por digest com `.trivyignore`, CRITICAL/HIGH, `--ignore-unfixed`.
5. Por último, `release:tree-<tree>` com `release.json` (schema `deploy/release.schema.json`,
   sem `promotion_id`) e o `compose.yaml` renderizado. Esse push é o ponto de commit do
   build-once. Falha antes dele deixa a tree sem release, e o próximo push refaz o build.

Reconstruir a mesma tree exige apagar `release:tree-<tree>` no GHCR. Prefira um commit novo.

Reproduzir o dist localmente:

```bash
docker buildx build --target dist -f apps/web_dashboard/Dockerfile -o type=local,dest=/tmp/dist .
```

## Release por tree para o `main`

O `main` recebe exatamente a tree que o build publicou. O commit do release tem a tree do
`develop` e o `main` como pai, então o squash não muda a tree:

```bash
git fetch origin
TREE="$(git rev-parse 'origin/develop^{tree}')"
C="$(git commit-tree "$TREE" -p origin/main -m "release: develop <sha curto> para main")"
git push origin "$C:refs/heads/release/<AAAA-MM-DD>"
gh pr create --base main --head release/<AAAA-MM-DD> --title "release: develop <sha curto> para main"
gh pr merge <pr> --squash --match-head-commit "$C"
```

Antes do merge:
- `release:tree-<TREE>` existe no GHCR (build verde do `develop` nessa tree);
- `origin/main` ainda é o pai de `C`, e não há outro PR aberto contra o `main`;
- os checks obrigatórios estão verdes em `C`.

O corpo do PR cita a tree, o commit do `develop` e o build do Jenkins que publicou o
artefato. Use `Refs`, nunca palavra de fechamento: o merge no `main` não fecha issue.

## Promoção (`main`)

Se a imagem do processor em produção é anterior à correção da
[#843](https://github.com/VINIClUS/CnesData/issues/843), confira antes as
[runs em `PUBLISHING`](aws-runtime-validation.md#runs-em-publishing-antes-de-trocar-a-imagem).

Disparada por polling no `main` depois do merge do release PR, ou à mão com parâmetros. Se um
build falhar antes do checkout, o polling para de ver o SCM: dispare o próximo à mão.

1. **Plan** (agente, só leitura AWS, a credencial `prod-tfvars`, o tfvars real e privado, e
   `ghcr-push` só no `resolve`):
   - `promote.sh resolve`: faz login no GHCR, resolve uma única vez a tag mutável
     `release:tree-<tree do HEAD>` para o digest do artefato (`out/release.ref`) e baixa por
     esse digest. Daí em diante só o `release.json` baixado é usado. Se a tag não existir,
     falha: o `main` nunca constrói.
   - `promote.sh` roda com `umask 077`: plano salvo, `plan.json` e saídas do tofu ficam só
     para o usuário do agente. Se o `aws-ra-env` falhar, o passo para antes do tofu. Ao sair,
     todo passo apaga o config temporário do `aws-ra-env` e a cópia do tfvars. O plano completo não é impresso nem arquivado; o console mostra
     só o resumo da guarda, e o `plan.json` não entra no stash.
   - Toda saída de um passo do `promote.sh` (crane, tofu, aws, traceback do boto3) chega ao
     console por um `sed -u` que troca o account id por `<aws_account>` no host do ECR, nos
     ARNs e no `registry with id` do ECR; o exit code do passo não muda. O `out/ecr.ref`
     (host do ECR) não é arquivado.
   - A `umask` não muda o modo dos arquivos já em disco: antes de todo comando tofu, o
     `promote.sh` volta os arquivos rastreados sob `infra/opentofu` ao modo do git (`0644`, ou
     `0755` se executável), porque o zip da lambda cutoff grava o modo no `source_code_hash`.
   - `promote.sh plan`: copia a credencial (gravada como `file<aleatório>.tmp`) com
     `umask 077` para `$WORKSPACE_TMP/prod.tfvars.json`, porque o tofu só lê var-file JSON
     pelo sufixo. Roda `tofu plan -var-file=<cópia> -var image_digest=<digest do
     data_processor>` em `infra/opentofu/env/prod`, apaga a cópia (também em falha, por
     `trap`), e segue com `tofu show -json` e `deploy/plan_guard.py`. A guarda recusa `delete`, `replace` fora de
     `aws_ecs_task_definition` e `create` de `aws_iam_*` sem `ALLOW_IAM_CHANGES=true`.
2. **Approve**: `input` com a tree, o digest do release, os digests de `central_api`,
   `data_processor` e `dashboard_dist`, e a lista endereço/ação do plano. Submitters
   `vinicius` e `claude-operator`, timeout de 12 h. Nenhum executor fica preso na espera.
3. **Promote** (`lock('cnesdata-production')` e `milestone`, mesmo commit do plan):
   1. `ecr`: `crane copy` do processor para o ECR com a tag `tree-<tree>` (o repositório tem
      tags imutáveis e expira imagens sem tag). Readback do digest.
   2. `apply`: `tofu apply` do plano salvo, imprimindo só a linha `Apply complete!` (as
      saídas não vão para o console). Se o state mudou desde o plan, o tofu recusa.
   3. `dashboard`: primeiro `deploy/dashboard/oidc.py` confere issuer, client_id e domain
      compilados no dist com `tofu output` (`cognito_issuer`, `cognito_client_id`,
      `cognito_domain`); `dashboard_oidc=mismatch names=...` (pool ou client recriado) para
      antes de publicar: atualize o `ENV` do `dist-build` e gere nova tree. Depois
      `deploy/dashboard/publish.py`: assets com `IfNoneMatch`, readback,
      `theme-init.js` e `index.html` por último, invalidação só desses dois. Antes de
      escrever, grava os entrypoints vigentes em `out/dashboard-previous.json`.
   4. `bundle`: `release.json` com `promotion_id`, `compose.yaml` de `deploy/api/compose.yaml`
      e `config.json` de `tofu output -json api_runtime_config` (canônico, validado por
      `carregar_config_json`). Push em `promotion:<promotion_id>`.
   5. `sign`: `sign-oci <bundle@digest>`.
   6. `deploy`: `ssh deploy-cnesdata@host deploy <bundle@digest>`. Se falhar, o host mantém a
      cor anterior.
   7. `smoke-api`: `/health/ready` e `/api/v1/system/health`.
   8. `smoke-release`: imagem das task definitions igual a `<ECR>@<digest>` e `index.html` do
      CloudFront com o sha do dist.
   9. `tag`: `prod/<AAAA-MM-DD>.<n>` no commit cuja tree foi implantada.

   Do `apply` ao `smoke-release`, um único `catch` trata qualquer falha:
   - se o `deploy` já tinha terminado, roda `ssh ... rollback` no host;
   - sempre restaura os entrypoints do dashboard a partir de `out/dashboard-previous.json`
     (`dashboard_rollback=skipped` quando a publicação nem começou);
   - cada rollback roda em `catchError`: a falha de um não impede o outro, e o build termina
     com falha. Uma falha só no `tag` não desfaz o release: crie a tag `prod/*` à mão no `commit`
     do `release.json` arquivado (num rollback por `RELEASE_TREE`, nunca no HEAD do `main`; ver
     [rollback.md](rollback.md#falha-no-meio-da-promoção)).
   - Os timeouts são por passo e nunca contam a espera pelo executor do `linux-prod`, pelo
     `cnesdata-production` ou pelo `vps-ci-slot`:
     - Plan: 10 min no `resolve` e 30 min no `plan`, dentro do slot;
     - Promote: 20 min no `ecr`, 60 min do `apply` ao `smoke-release`, dentro do slot, e 10 min
       na `tag`;
     - cada rollback tem 15 min próprios.
   - Quando os 60 min estouram, o `catch` roda fora desse timeout, então os rollbacks não são
     cortados por ele. Se um rollback estourar os 15 min dele, o console não mostra
     `dashboard_rollback=` ou o fim do `ssh ... rollback`. Nesse caso, rode à mão
     `ssh deploy-cnesdata@host rollback` e restaure o dashboard com
     `deploy/ci/promote.sh rollback-dashboard` no workspace do build, com as credenciais AWS.
   - O `catch` não desfaz o `apply`: depois de uma falha a partir dele, o processor e a state
     machine podem ficar na release nova com a API na anterior. Ver
     [rollback.md](rollback.md#falha-no-meio-da-promoção).

## Rollback

Ver [rollback.md](rollback.md): promote com `RELEASE_TREE`, rollback só da API e do dashboard,
e o que cada caminho não volta.

## Falhas comuns

| Sintoma | Ação |
|---|---|
| `registry_error` no `state` | Credencial ou rede do GHCR. Não é "ausente": corrija e rode de novo. |
| `release=already_present` | Outra execução publicou a tree. Nada a fazer. |
| `plan_guard=refused` | Leia o endereço e o motivo. Nunca contorne mudando a guarda no mesmo PR da mudança. |
| `ecr=digest_mismatch` | A tag `tree-<tree>` no ECR aponta para outro digest. Investigue antes de seguir. |
| `static_release=REJECTED_OVERWRITE` | Asset imutável com conteúdo diferente no bucket. Não sobrescreva. |
| `dashboard_rollback=residual` | Primeira publicação: não há entrypoint anterior para restaurar. |

## Pré-requisitos fora deste repositório

- Pacotes GHCR privados. Os passos `resolve`, `ecr`, `dashboard`, `bundle` e `sign` fazem
  login com `ghcr-push` (`crane auth login`, token por stdin) no `DOCKER_CONFIG` do stage,
  fora do HOME. Nenhum passo depende do login de outro. O `post` de cada stage apaga esse
  `DOCKER_CONFIG`. O `resolve` roda antes do `input`, então o Plan também recebe `ghcr-push`,
  que tem escrita: uma credencial só de leitura do GHCR na pasta `cnesdata-prod` restauraria
  "nada além de leitura antes do `input`".
- Pacote GHCR `promotion`: o `config.json` tem ARNs e ids de rede. O deploy no host lê com um
  token de leitura.
- Credencial secret file `prod-tfvars` na pasta `cnesdata-prod` (o repo só tem
  `prod.tfvars.example.json`, com placeholders) e as saídas `api_runtime_config` e
  `dashboard_bucket_name`.
- Agente com as ferramentas e wrappers do contrato (`buildctl`, `crane`, `oras`, `trivy`,
  `cosign`, `tofu`, `aws`, `aws-ra-env`, `sign-oci`, `uv`).

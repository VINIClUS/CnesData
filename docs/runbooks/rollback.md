# Rollback de produção (Jenkins)

Três caminhos, do mais completo ao mais rápido. O fluxo de entrega e os passos do promote
estão em [release.md](release.md).

| Caminho | Volta | Não volta |
|---|---|---|
| Promote com `RELEASE_TREE` | Imagens da API e do processor, dist do dashboard | HCL, compose, scripts e config do `main` atual; dados |
| Só a API (`rollback-api`) | API para a cor anterior | Processor, state machine, dashboard; dados |
| Só o dashboard (`rollback-dashboard`) | `index.html` e `theme-init.js` anteriores | API, processor; dados |

Nenhum caminho mexe em dados: o que o processor novo gravou no DynamoDB e no S3 (raw e
serving) continua lá.

O processor antigo, porém, continua gravando. Uma imagem anterior à correção da
[#843](https://github.com/VINIClUS/CnesData/issues/843) pode retomar uma run antiga e fazer o
dashboard voltar a dados antigos, e a imagem nova não desfaz isso. Antes do caminho 1, confira as
[runs em `PUBLISHING`](aws-runtime-validation.md#runs-em-publishing-antes-de-trocar-a-imagem).

## 1. Promote com `RELEASE_TREE`

Rode o job `cnesdata-prod/promote` com `RELEASE_TREE=prod/<AAAA-MM-DD>.<n>`, a tag da
release boa, ou com a tree de 40 hex. Vazio é a tree do HEAD do `main`.

- O `resolve` busca a tag `prod/*`, resolve a tree e então `release:tree-<tree>` no GHCR,
  uma vez, para o digest. Sem esse artefato no GHCR não há rollback por este caminho: não
  apague artefatos `release:tree-*` de releases que já foram para produção.
- Plano, guarda, `input`, `apply`, dashboard, bundle assinado, `deploy`, smokes e tag são os
  mesmos de uma promoção normal. A aprovação mostra a tree e os digests antigos.
- Vêm da release antiga só os três digests do `release.json` (`central_api`,
  `data_processor`, `dashboard_dist`). Vêm do HEAD do `main`: o HCL de
  `infra/opentofu/env/prod`, `deploy/api/compose.yaml`, `deploy/ci/promote.sh`, os módulos
  de `deploy/` e o `api_runtime_config` do state.
- Se a release ruim mudou HCL, compose ou config, este caminho não desfaz a mudança. Reverta
  no `develop` e faça uma entrega nova (build, release por tree, promote).
- O `ecr` copia a imagem só se a tag `tree-<tree>` ainda não existe no ECR; se existe (tree já
  promovida pelo Jenkins), só confere o digest.
- O dashboard volta pela republicação do dist antigo: os assets já existem com o mesmo
  conteúdo e só os entrypoints são reescritos.
- A tag nova `prod/<hoje>.<n>` aponta para o commit que produziu a tree antiga. Assim, um
  `RELEASE_TREE` com essa tag resolve depois os mesmos digests.

Ensaio: em 2026-12-16 a produção foi de N+1 para N (`RELEASE_TREE=prod/2026-12-16.1`) e de
volta para N+1, os três promotes com sucesso.

## 2. Só a API

Para voltar a API em minutos, sem plano nem aprovação. Rode no agente que tem a credencial
de deploy, com a chave `deploy-ssh` no `ssh-agent`:

```bash
DEPLOY_KNOWN_HOSTS=<known_hosts do deploy> deploy/ci/promote.sh rollback-api
```

O passo lê `CNESDATA_DEPLOY_SSH_HOST` e `CNESDATA_DEPLOY_SSH_PORT` do agente e roda
`ssh deploy-cnesdata@<host> rollback`. O CnesData usa só dois verbos do forced command:
`deploy <bundle@digest>` e `rollback`. O host volta a API para a cor anterior.

Depois disso, o processor, a state machine e o dashboard seguem na release nova, e a última
tag `prod/*` não descreve mais a API. Realinhe com o caminho 1 para a última tag boa, ou com
uma correção para frente.

## 3. Só o dashboard

No workspace do job de promote, com as credenciais AWS do job (Roles Anywhere) e o
`out/dashboard-previous.json` gravado pelo build que publicou o dist:

```bash
deploy/ci/promote.sh rollback-dashboard
```

O passo copia as versões anteriores de `index.html` e `theme-init.js` (gravadas antes da
publicação) por cima das atuais e confere o checksum. `dashboard_rollback=skipped` indica que
a publicação nem começou; `dashboard_rollback=residual` indica que não havia par anterior
completo (primeira publicação).

Limites deste caminho:
- O `out/dashboard-previous.json` não é arquivado, e o `resolve` do próximo promote apaga o
  `out/` do workspace. Depois de qualquer promote seguinte, este caminho não existe mais; use o
  caminho 1.
- O rollback manual do dashboard dura só até o próximo promote, que publica de novo os
  entrypoints do dist da release que ele promove.

## Falha no meio da promoção

Do `apply` ao `smoke-release`, o promote trata qualquer falha sozinho:

- se o `deploy` já tinha terminado, roda o caminho 2;
- sempre roda o caminho 3;
- um rollback que falha não impede o outro, e o build termina com falha.

O `apply` não é desfeito. Depois de uma falha a partir dele, as task definitions do processor
e a state machine ficam na release nova, com a API e o dashboard na anterior. Corrija e rode
o promote de novo, ou rode o caminho 1 com a última tag `prod/*` para alinhar tudo.

Cada rollback automático tem 15 min. Se o console não mostrar `dashboard_rollback=` ou o fim
do `rollback` da API, rode os caminhos 2 e 3 à mão.

Uma falha só na `tag` não desfaz nada: a release está no ar. Crie a tag à mão, com o próximo
número do dia, no `commit` do `release.json` arquivado pelo build (`out/release/release.json`).
Ele serve na promoção e no rollback. Num rollback por `RELEASE_TREE`, nunca use o HEAD do `main`:
o HEAD tem a tree ruim, e uma tag nele faria o caminho 1 reimplantar a release ruim depois. No
rollback, é o mesmo alvo do passo `tag`. Na promoção normal, o passo usa o HEAD, de mesma tree.

```bash
git ls-remote --tags origin 'refs/tags/prod/*' \
  | uv run --locked --no-dev --package cnes-infra python -m deploy.release next-tag
COMMIT="$(jq -r .commit release.json)"
git fetch origin
git tag <tag> "$COMMIT" && git push origin "refs/tags/<tag>"
```

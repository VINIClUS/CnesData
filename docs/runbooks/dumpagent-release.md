# dumpagent — Corte de Release, Dry-run, Canais, Rollback

## Visão geral

O release do dumpagent Go tem GitHub Releases como registro canônico de versões (tag,
notas, checksums) e R2 como camada primária de distribuição, com o mesmo binário também
publicado como asset do Release (fallback).

O release é feito pelo job Jenkins `cnesdata-edge/dumpagent`: `Jenkinsfile.dumpagent` sempre
do `main`, passos em `deploy/ci/dumpagent.sh` e módulos `deploy/dumpagent/`.

## Cortando um release pelo Jenkins

Parâmetros: `TAG` (`dumpagent-go-v<semver>`) e `DRY_RUN`. O watcher de tags dispara o job
com `DRY_RUN=false` para cada tag `dumpagent-go-v*` nova; uma execução manual começa em
`DRY_RUN=true`.

```bash
git tag dumpagent-go-v0.1.0
git push origin dumpagent-go-v0.1.0
```

| Estágio | O que faz |
|---|---|
| Resolve | Valida a tag e o canal; o commit da tag precisa ser ancestral de `origin/main`. Cria um worktree da tag em `out/src` e faz `git lfs pull` (fixtures DBF dos testes Go). |
| Preflight R2 | `head-object` de `release.json` e do zip no prefixo de destino precisa dar 404. Qualquer outro erro bloqueia. |
| Gate Go | No worktree da tag, com o toolchain fixado (abaixo): tidy, drift do OpenAPI, `golangci-lint run`, fronteiras de import (`GOOS=windows golangci-lint run --enable-only depguard` e `golangci-lint fmt --diff`, só quando o `.golangci.yml` da tag declara as regras; tag anterior a elas loga `gate_go_lint_skipped reason=tree_without_rules`), `go vet`, `go test -race` (só ele com `CGO_ENABLED=1`) com cobertura ≥ 65% no conjunto filtrado. A integração Firebird no Windows não roda aqui; ela fica no `dump-agent-go-extended.yml`, de disparo manual. |
| Build | Mesmo toolchain fixado. `CGO_ENABLED=0 GOOS=windows GOARCH=amd64 -trimpath`, zip só com o exe, sha256 e `release.json` validado contra `docs/contracts/dumpagent-update-manifest.schema.json`. |
| GitHub draft | Release em draft (`--prerelease` no canal `rc`, notas geradas) com os 3 assets. Release já publicado é recusado. |
| R2 objects | Zip, sha256 e `release.json` imutáveis (`max-age=31536000, immutable`). |
| GitHub undraft | O Release sai de draft; o `fallback_url` passa a ser público. |
| R2 channel | Última escrita: `dumpagent/<canal>/latest.json` com `--metadata-directive REPLACE` e `max-age=60`; não rebaixa um canal que já tem versão mais nova. |

Toolchain do Gate e do Build: Go `1.26.12` e `golangci-lint` `2.14.0` (linux-amd64), baixados
com `curl` de `go.dev/dl` e do release do golangci-lint para `out/toolchain/` e conferidos por
sha256 fixado em `deploy/ci/dumpagent.sh`, com `GOTOOLCHAIN=local`; o Go no `PATH` do agente
não é usado. O agente precisa de `curl`, `tar` e `sha256sum` em x86_64. A série do Go acompanha
o `go-version` do job `lint-test-coverage` do `ci.yml` e a versão do lint, o
`go install` desse job; `tests/deploy/test_dumpagent_toolchain.py` trava as duas e os sha256
oficiais.

O `-race` exige cgo, então o agente `linux-prod` também precisa de `gcc` e `libc6-dev`. Sem o
compilador (`${CC:-gcc}` fora do `PATH`), o Gate para antes de baixar o toolchain com
`dumpagent_gate=missing_c_compiler cc=gcc`. O Build cruza para Windows com cgo desligado e não
usa o compilador.

Com `DRY_RUN=true` só rodam Resolve, Preflight, Gate, Build e R2 objects, em
`dumpagent/_dryrun/<build>/<versão>/`. O manifesto aponta para esse prefixo.

O canal é a última escrita e só aponta para URLs já públicas (o `url` no R2 e o
`fallback_url` do Release publicado). Se o undraft falhar, o canal não é escrito.

Recuperação depois de uma falha:
- Antes de "R2 objects" (Resolve, Preflight, Gate, Build, GitHub draft): rode o job de novo com a
  mesma `TAG`. O draft é reaproveitado e os assets são substituídos.
- Em "R2 objects" ou depois: a versão está queimada. Os objetos no R2 são imutáveis e um novo
  build da mesma `TAG` para no Preflight com
  `version_already_published ... action=publish_new_version`.
  - Corrija a causa e publique uma versão nova (patch ou `-rc.N` seguinte) com uma tag nova.
  - O canal só passa a apontar para a versão nova.
  - O Release da versão queimada fica em draft ou publicado sem canal. Apague-o à mão se não
    servir como registro.

O Release é criado pela API REST do GitHub (o agente não tem `gh`).

O manifesto de update (`release.json` / `latest.json`) é o contrato consumido por um
futuro cliente de update check / self-update (fora de escopo deste PR — ver "Fora de
escopo" abaixo). Schema: `docs/contracts/dumpagent-update-manifest.schema.json`.

## Convenção de tag e canal

Tag: `dumpagent-go-v<versão>`. A versão publicada é a tag menos o prefixo
`dumpagent-go-`. Canal derivado por regex, nunca por substring:

| Padrão da versão | Canal | Comportamento |
|---|---|---|
| `v<major>.<minor>.<patch>` | `stable` | promove `dumpagent/stable/latest.json` |
| `v<major>.<minor>.<patch>-(rc\|beta\|alpha).<n>` | `rc` | `--prerelease`; promove `dumpagent/rc/latest.json` |
| qualquer outro formato | — | o job falha no Resolve com `version_invalid` |

Um release `stable` **não** move o manifesto `rc` (e vice-versa). Uma máquina no canal
`rc` não rola para `stable` automaticamente — é o que "canal" significa. Limpeza de um
`rc` obsoleto (apontar `rc/latest.json` de volta para o último `stable`) é ação manual do
operador, não automática.

## `min_supported_version`

Lido de `apps/dump_agent_go/MIN_SUPPORTED_VERSION` (arquivo versionado, uma linha) a cada
release. Representa a versão mínima de agente que pode aplicar este update
automaticamente — abaixo dela, presume-se mudança de config/protocolo incompatível e o
agente deve seguir o runbook manual (`dumpagent-install-windows.md`). Bump deliberado,
revisado em PR, junto com a mudança que quebra compatibilidade — nunca calculado
automaticamente pelo job.

## Upgrade de agentes que rodaram a `dumpagent-go-v0.1.3-rc.1` (#764)

A rc.1 gravou o raw CNES_LOCAL (`CNES_VINCULO`) com nomes de coluna Firebird. O raw saiu
nulo, exceto `SEXO` e `CNES`, e o delta store do agente confirmou a identidade colapsada
`(null, CNES, null, null, null)`. A primeira release com o conserto (#765) não muda
`MIN_SUPPORTED_VERSION` nem força FULL no upgrade, porque os agentes `v0.1.2` só têm o
caminho raw CNES com `AGENT_RAW_MODE=true`. Com ela, a `v0.1.2` tem o mesmo defeito. O que segue
vale para agentes que rodaram CNES_LOCAL na rc.1 ou nesse modo da `v0.1.2`.

O extrator CNES lê o estado **corrente** do CNES.GDB. O SQL só filtra `CODMUNGEST`, e a
competência do job só rotula o store e o manifest. Por isso:

- **Competência corrente:** refazer pelo procedimento abaixo.
- **Competências passadas com raw da rc.1:** reextrair não recupera o estado daquele mês. Um
  FULL enfileirado para elas gravaria o estado de hoje com o rótulo do mês passado, então não
  enfileire nenhum job CNES_LOCAL para elas. O raw, o normalizado e o serving dessas
  competências derivados da rc.1 são inválidos: descarte-os ou marque-os como inválidos, e
  não reprocesse a partir deles.
  Hoje não há mecanismo nem rota para marcar normalizado e serving como inválidos; até existir,
  isso é ação manual do operador.

Procedimento para a competência corrente, nesta ordem:

1. Depois do upgrade, conferir que o outbox do agente drenou. O log do boot não pode ter
   `raw_replay_pending` nem `raw_drain_pending`, e os jobs da rc.1 dessa competência devem
   estar terminais no control plane (`SUCCEEDED`, `FAILED_FINAL` ou `CANCELED`).
2. Conferir se há job CNES_LOCAL com `requested_snapshot_mode=DELTA` em `PENDING` ou
   `LEASED` para a competência. Um DELTA `PENDING` não pode ser cancelado (`cancel_job` só
   aceita `LEASED`). Esperar que ele fique terminal (`SUCCEEDED`, `FAILED_FINAL` ou
   `CANCELED`) e só então seguir para o passo 3. O FULL do passo 3 abre uma cadeia nova
   (`sequence` 1) e substitui o que esse DELTA produziu.
3. Enfileirar o FULL só de CNES_LOCAL (ver "Enqueue" em `raw-edge-jobs.md`). O FULL
   substitui o estado confirmado no delta store do agente. Use uma `Idempotency-Key` nova a
   cada tentativa (`refaz-764-AAAA-MM-<n>`). Repetir a mesma chave dentro de 24 h devolve os
   jobs já criados e não enfileira nada.

   ```bash
   curl -fsS -X POST "$CENTRAL_API_URL/api/v1/admin/raw-jobs/enqueue" \
     -H "X-Admin-Token: $ADMIN_TOKEN" \
     -H 'Idempotency-Key: refaz-764-AAAA-MM-<n>' \
     -H 'Content-Type: application/json' \
     -d '{"tenant_id":"354130","agent_id":"AGENT_ID","competencia":"AAAA-MM",
          "sources":["CNES_LOCAL"],"cnes_snapshot_mode":"FULL"}'
   ```

4. Criar o run de reprocessamento da competência, que refaz o normalizado e o serving. Ele
   não é automático: um manifest aceito só lança os runs que já esperam por ele
   (`on_raw_manifest_accepted`). Também não há rota admin; a criação passa por
   `RunAuthorizationService.authorize_and_create`.

**Sintoma:** `delta_identity_repeated` no normalize CNES_LOCAL de uma competência. Causas
conhecidas:

- um DELTA rodou sobre o estado da rc.1 antes do FULL;
- a identidade (CPF, CNES, CBO, tipo de vínculo, SUS) se repete em duas ou mais linhas e alguma
  delas mudou. Desde o raw schema 2, renomear ou retipar o estabelecimento também conta como mudança
  em todas as linhas dele. A correção de fundo no agente é a #929.

Na competência corrente, refazer os passos 2 a 4 nos dois casos. A recusa não chega ao agente, então
a competência só volta com esse FULL manual. Enquanto a identidade continuar repetida, uma nova
mudança nela trava o DELTA outra vez. Numa competência passada, não enfileire FULL: se a causa for a
rc.1, descartar como descrito acima; se for identidade repetida, o que já foi publicado continua
válido.

## Upgrade sobre identidade CNES_LOCAL fora da forma canônica (PR #773)

O agente com o PR #773 grava o raw CNES_LOCAL na forma canônica (RQ-012 em
`docs/data-dictionary-firebird-bigquery.md`) e trata vazio e nulo como o mesmo valor na chave da
identidade. Um delta store confirmado por um build anterior guarda a identidade como veio do
Firebird. A chave muda em cada linha com um campo da identidade (CPF, CNES, CBO, TIPO_VINCULO,
SUS) fora da forma canônica (CPF com 10 dígitos, CNES com 6, espaço no fim) ou vazio (`''`).
Campo nulo não muda a chave. O CNS não é identidade e só tem trim: uma linha com só o CNS fora
da forma sai como `U` e não é recusada. Onde a chave muda, o primeiro DELTA depois do upgrade
emite `D` da identidade antiga e `I` da nova, e o normalize recusa o delta com
`delta_identity_repeated`. Não é uma recusa só: o store do agente já fica canônico, mas todo
normalize seguinte reaplica a cadeia por esse delta e é recusado até um FULL abrir a
`sequence` 1. Por isso, o primeiro CNES_LOCAL da competência corrente depois do upgrade é FULL
(o padrão do enqueue); não enfileire DELTA antes dele.

Só builds de desenvolvimento são afetados: os feitos de um commit que contém o `b2e2daf1`
(#765) e não contém o `714db1c5` (squash do PR #773). O `agent_version` deles é `dev` (build
sem `-X main.Version`) ou `v0.1.2-<n>-g<sha>` (`make build`, via `git describe`). Os agentes
`v0.1.2` com `AGENT_RAW_MODE=true` e os da `v0.1.3-rc.1` já refazem o FULL pela
seção anterior, e nenhuma tag `dumpagent-go-*` contém o `b2e2daf1`.

Se o sintoma aparecer na competência corrente, seguir os passos 2 a 4 da seção anterior. Numa
competência passada, vale a regra da rc.1 na seção anterior: não se reextrai nem se enfileira
job CNES_LOCAL para ela, e o normalize dela continua recusado.

## Upgrade para o raw CNES_LOCAL schema 2 (#902)

A primeira versão com a #902 envia nome e tipo do estabelecimento no raw CNES_LOCAL, com
`schema_version` `"2"` ([contrato](../contracts/cnes-local-raw-v2.md)). As outras fontes não mudam.
**O primeiro job CNES_LOCAL de cada competência depois da atualização tem de ser FULL.** O resync
não é automático, e a mesma regra vale ao voltar para uma versão com schema 1.

A regra é para a competência que ainda vai receber job, em geral só a corrente. Não enfileire FULL
de competência passada por causa do upgrade: o extrator lê o estado corrente do CNES.GDB e gravaria
os dados de hoje com o rótulo daquele mês.

1. Antes de atualizar, pare de enfileirar `cnes_snapshot_mode=DELTA` e espere todo job CNES_LOCAL
   `PENDING` ou `LEASED` ficar terminal. Um DELTA que sobrar será recusado depois do upgrade.
2. Atualize sem `--purge`. O que a versão anterior deixou no outbox sai como foi gravado, no
   schema 1, e não é recusado por isso. Espere o log parar de mostrar `raw_replay_pending` e
   `raw_drain_pending`.
3. Enfileire o FULL só de CNES_LOCAL, com uma `Idempotency-Key` nova a cada tentativa:

   ```bash
   curl -fsS -X POST "$CENTRAL_API_URL/api/v1/admin/raw-jobs/enqueue" \
     -H "X-Admin-Token: $ADMIN_TOKEN" \
     -H 'Idempotency-Key: schema2-AAAA-MM-<n>' \
     -H 'Content-Type: application/json' \
     -d '{"tenant_id":"354130","agent_id":"AGENT_ID","competencia":"AAAA-MM",
          "sources":["CNES_LOCAL"],"cnes_snapshot_mode":"FULL"}'
   ```

4. Só volte a enfileirar DELTA depois que o FULL ficar `SUCCEEDED`.

**Sintoma de DELTA antes do FULL:** o `central_api` recusa o manifesto com 409 e
`SCHEMA_INCOMPATIBLE`, e o job termina em `FAILED_FINAL`. Nada é publicado. Os DELTA seguintes
falham no agente com `raw_source_failed` e `force_full=required`. Para corrigir, faça o passo 3.

## Verificação pós-release

```bash
BASE=https://releases.cnesdata.com.br
CH=stable   # ou rc

curl -sI "$BASE/dumpagent/v0.1.0/windows-amd64/dumpagent-v0.1.0-windows-amd64.zip" \
  | grep -i cache-control        # esperado: public, max-age=31536000, immutable
curl -sI "$BASE/dumpagent/$CH/latest.json" | grep -i cache-control
  # esperado: public, max-age=60, must-revalidate

M=$(curl -s "$BASE/dumpagent/$CH/latest.json")
curl -sLo /tmp/dumpagent.zip "$(jq -r '.artifacts["windows-amd64"].url' <<<"$M")"
echo "$(jq -r '.artifacts["windows-amd64"].sha256' <<<"$M")  /tmp/dumpagent.zip" | sha256sum -c -

gh release view dumpagent-go-v0.1.0 --json isDraft,isPrerelease,assets,body
  # esperado: isDraft=false, assets com 3 itens (.zip, .sha256, release.json)
```

## Primeiro release: notas geradas

O draft é criado com `generate_release_notes` da API REST, que calcula as notas contra o
Release anterior. Como não existe nenhum Release anterior ao primeiro corte, as notas geradas
abrangem todo o histórico do repositório — editar manualmente via
`gh release edit dumpagent-go-v0.1.0 --notes-file notas.md` antes de divulgar.
Releases seguintes não têm esse problema.

## Re-execução

Ver "Recuperação depois de uma falha" acima. Publicar uma versão nova sob a mesma tag
**não é suportado** — o Preflight existe justamente para impedir isso, já que municípios
podem já ter baixado o binário anterior.

## Rollback — kill switch operacional

O kill switch só muda a versão que o canal oferece a quem baixa por ele. O agente ainda não lê o
manifesto, então máquina já instalada continua na versão ruim: nela, reinstale à mão a versão Go
anterior ([dumpagent-rollback.md](dumpagent-rollback.md#voltar-para-a-versão-go-anterior)). A
tabela de lá diz quais versões ainda falam com o servidor.

Não requer rebuild. Reescrever o manifesto do canal para apontar para a versão anterior. `PREVIOUS`
deve ser do mesmo canal (o `release.json` leva o campo `channel`), salvo a limpeza manual de um `rc`
obsoleto para o último `stable`.

Em 2026-12-23 nenhum canal tem destino bom: no `stable`, `v0.1.0` e `v0.1.1` não têm cliente raw;
no `rc`, a `v0.1.3-rc.1` tem o defeito da #764. Se a versão corrente falhar, publique uma nova. O
`stable` aponta hoje para a `v0.1.2`, que não serve para instalação nova (ver
[tabela](dumpagent-rollback.md#escolha-a-versão)).

```bash
BUCKET=cnesdata-releases
ENDPOINT=https://<account>.r2.cloudflarestorage.com
PREVIOUS=<versão anterior>   # com o v
CHANNEL=<stable ou rc>   # canal que aponta para a versão ruim
# --metadata-directive REPLACE is required: aws s3 cp defaults to COPY for an
# S3-to-S3 copy, which would silently keep the source's 1-year immutable
# header and defeat the 60s propagation this rollback depends on.
aws s3 cp "s3://$BUCKET/dumpagent/$PREVIOUS/release.json" \
  "s3://$BUCKET/dumpagent/$CHANNEL/latest.json" \
  --metadata-directive REPLACE \
  --cache-control 'public, max-age=60, must-revalidate' \
  --content-type application/json \
  --endpoint-url "$ENDPOINT"
```

O canal passa a oferecer a versão anterior em até 60s (TTL do manifesto). Não volte ao agente
Python, nem em crash loop: o servidor não aceita mais o protocolo dele.

## Fora de escopo (deste PR)

- Cliente Go de update check / self-update (`internal/updater`) — vai consumir este
  contrato. Ainda não existe: é trabalho em andamento. Este runbook cobre só a distribuição.
- Assinatura de código (Authenticode) — binários seguem não-assinados; whitelist de AV
  por município continua necessária (ver `dumpagent-install-windows.md`).
- Endpoint de update no `central_api` / pin de versão por tenant.

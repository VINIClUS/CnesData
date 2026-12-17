# dumpagent — Corte de Release, Dry-run, Canais, Rollback

## Visão geral

O release do dumpagent Go tem GitHub Releases como registro canônico de versões (tag,
notas, checksums) e R2 como camada primária de distribuição, com o mesmo binário também
publicado como asset do Release (fallback).

**Fluxo novo (Jenkins):** job `cnesdata-edge/dumpagent`, `Jenkinsfile.dumpagent` sempre do
`main`, passos em `deploy/ci/dumpagent.sh` e módulos `deploy/dumpagent/`. Ver a seção
"Cortando um release pelo Jenkins" abaixo.

**Legado até o R1:** `.github/workflows/dump-agent-go-release.yml`, grafo
`resolve → preflight → gate → build → github-release → publish-r2 → promote`. Continua no
repositório até o primeiro release real pelo Jenkins; não dispare os dois para a mesma tag.

## Cortando um release pelo Jenkins

Parâmetros: `TAG` (`dumpagent-go-v<semver>`) e `DRY_RUN`. O watcher de tags dispara o job
com `DRY_RUN=false` para cada tag `dumpagent-go-v*` nova; uma execução manual começa em
`DRY_RUN=true`.

| Estágio | O que faz |
|---|---|
| Resolve | Valida a tag e o canal; o commit da tag precisa ser ancestral de `origin/main`. Cria um worktree da tag em `out/src` e faz `git lfs pull` (fixtures DBF dos testes Go). |
| Preflight R2 | `head-object` de `release.json` e do zip no prefixo de destino precisa dar 404. Qualquer outro erro bloqueia. |
| Gate Go | No worktree da tag, com o toolchain fixado (abaixo): tidy, drift do OpenAPI, `golangci-lint`, `go vet`, `go test -race` (só ele com `CGO_ENABLED=1`) com cobertura ≥ 65% no conjunto filtrado. A integração Firebird no Windows continua no `dump-agent-go.yml` de PR. |
| Build | Mesmo toolchain fixado. `CGO_ENABLED=0 GOOS=windows GOARCH=amd64 -trimpath`, zip só com o exe, sha256 e `release.json` validado contra `docs/contracts/dumpagent-update-manifest.schema.json`. |
| GitHub draft | Release em draft (`--prerelease` no canal `rc`, notas geradas) com os 3 assets. Release já publicado é recusado. |
| R2 objects | Zip, sha256 e `release.json` imutáveis (`max-age=31536000, immutable`). |
| GitHub undraft | O Release sai de draft; o `fallback_url` passa a ser público. |
| R2 channel | Última escrita: `dumpagent/<canal>/latest.json` com `--metadata-directive REPLACE` e `max-age=60`; não rebaixa um canal que já tem versão mais nova. |

Toolchain do Gate e do Build: Go `1.26.12` e `golangci-lint` `2.14.0` (linux-amd64), baixados
com `curl` de `go.dev/dl` e do release do golangci-lint para `out/toolchain/` e conferidos por
sha256 fixado em `deploy/ci/dumpagent.sh`, com `GOTOOLCHAIN=local`; o Go no `PATH` do agente
não é usado. O agente precisa de `curl`, `tar` e `sha256sum` em x86_64. A série do Go acompanha
o `go-version` do job `lint-test-linux` do `dump-agent-go.yml` e a versão do lint, o
`go install` desse job; `tests/deploy/test_dumpagent_toolchain.py` trava as duas e os sha256
oficiais.

O `-race` exige cgo, então o agente `linux-prod` também precisa de `gcc` e `libc6-dev`. Sem o
compilador (`${CC:-gcc}` fora do `PATH`), o Gate para antes de baixar o toolchain com
`dumpagent_gate=missing_c_compiler cc=gcc`. O Build cruza para Windows com cgo desligado e não
usa o compilador.

Com `DRY_RUN=true` só rodam Resolve, Preflight, Gate, Build e R2 objects, em
`dumpagent/_dryrun/<build>/<versão>/`. O manifesto aponta para esse prefixo.

A ordem é a mesma do workflow legado: o canal é a última escrita e só aponta para URLs já
públicas (o `url` no R2 e o `fallback_url` do Release publicado). Se o undraft falhar, o canal
não é escrito.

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

Diferenças em relação ao workflow legado: o dry-run passa pelo gate e usa o número do build
do Jenkins no prefixo; o Release é criado pela API REST (o agente não tem `gh`).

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
| qualquer outro formato | — | workflow falha em `resolve` com `version_invalid` |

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
automaticamente pelo workflow.

## Cortando um release pelo workflow legado

### 1. Dry-run primeiro (sempre)

Actions → `dump-agent-go-release` → Run workflow → `version`: `v0.0.1-rc.1` (ou a próxima
versão real em formato rc). Não cria tag, não cria Release, não publica em
`dumpagent/<canal>/latest.json` — escreve em `dumpagent/_dryrun/<run_id>/` no R2.

Verifica: credenciais R2, comportamento de checksum do AWS CLI contra o endpoint R2,
geração e validação do manifesto contra o schema — com raio de impacto zero.

```bash
BASE=https://releases.cnesdata.com.br
Z=dumpagent-v0.0.1-rc.1-windows-amd64.zip
curl -sI "$BASE/dumpagent/_dryrun/<run_id>/v0.0.1-rc.1/windows-amd64/$Z"
```

### 2. Tag real

```bash
git tag dumpagent-go-v0.1.0
git push origin dumpagent-go-v0.1.0
```

Isso dispara `preflight` (bloqueia se a versão já existe no R2), `gate` (reusa os gates
de PR do dump-agent-go: lint, vet, race tests, cobertura ≥65%, drift do OpenAPI client,
integração Firebird no Windows — ~15-20min), `build`, `github-release` (Release criado
como **draft**), `publish-r2`, e por fim `promote` (undraft do Release + escreve o
manifesto do canal — **último passo do pipeline**: nada é descobrível antes disso).

### 3. Verificação pós-release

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

### Primeiro release: notas geradas

`gh release create --generate-notes` calcula as notas contra o Release anterior. Como
não existe nenhum Release anterior ao primeiro corte, as notas geradas abrangem todo o
histórico do repositório — editar manualmente via
`gh release edit dumpagent-go-v0.1.0 --notes-file notas.md` antes de divulgar.
Releases seguintes não têm esse problema.

## Idempotência / re-execução

| Passo | Comportamento em re-run |
|---|---|
| `preflight` | Falha com `version_already_published` se a versão já existe no R2 |
| `gh release create` | Guardado por `gh release view` — não duplica |
| `gh release upload` | `--clobber` — substitui os assets |
| Objetos versionados no R2 | Guardados por `preflight`; forçar sobrescrita exige apagar o prefixo à mão |
| `gh release edit --draft=false` | Idempotente |
| Cópia do manifesto de canal | Idempotente (mesma origem) |

Publicar uma versão nova sob a mesma tag **não é suportado** — o `preflight` existe
justamente para impedir isso, já que municípios podem já ter baixado o binário anterior.

## Rollback — kill switch operacional

Não requer rebuild. Reescrever o manifesto do canal para apontar para a versão anterior:

```bash
BUCKET=cnesdata-releases
ENDPOINT=https://<account>.r2.cloudflarestorage.com
# --metadata-directive REPLACE is required: aws s3 cp defaults to COPY for an
# S3-to-S3 copy, which would silently keep the source's 1-year immutable
# header and defeat the 60s propagation this rollback depends on.
aws s3 cp "s3://$BUCKET/dumpagent/v0.1.0/release.json" \
  "s3://$BUCKET/dumpagent/stable/latest.json" \
  --metadata-directive REPLACE \
  --cache-control 'public, max-age=60, must-revalidate' \
  --content-type application/json \
  --endpoint-url "$ENDPOINT"
```

Propaga em até 60s (TTL do manifesto do canal). Para rollback de Go para Python (crash
loop, corrupção de dados), ver `dumpagent-rollback.md` — esse caminho reinstala o agente
Python e é o recurso de último caso; a reescrita de manifesto acima é preferível sempre
que o binário Go em si não for o problema.

## Fora de escopo (deste PR)

- Cliente Go de update check / self-update (`internal/updater`) — consome este contrato,
  mas não existe ainda. O que este runbook cobre é só a distribuição.
- Assinatura de código (Authenticode) — binários seguem não-assinados; whitelist de AV
  por município continua necessária (ver `dumpagent-install-windows.md`).
- Endpoint de update no `central_api` / pin de versão por tenant.

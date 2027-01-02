# Agente de borda e contratos de API

Esta página detalha o agente que roda no município (`dump_agent_go`, o "edge"), o que ele lê de
cada fonte, como ele resiste a falhas e quais rotas do `central_api` ele e o dashboard usam. Leia
antes de mexer no agente, em uma rota ou nas fixtures. A visão geral e o glossário estão em
[architecture.md](../architecture.md); comandos de desenvolvimento, em
`apps/dump_agent_go/CLAUDE.md` e `apps/central_api/CLAUDE.md`.

## O que o agente extrai

Cada fonte gera um conjunto fixo de arquivos Parquet. A lista vive em `rawSubtypes`
(`apps/dump_agent_go/internal/manifest/raw_pairs.go`).

| Fonte | Origem local | Arquivos (subtipos) | Modo |
|---|---|---|---|
| `CNES_LOCAL` | Firebird `CNES.GDB` | `CNES_VINCULO` | delta ou completo |
| `SIHD` | Firebird do SIHD | `SIHD_INTERNACAO`, `SIHD_PROC_AIH` | completo |
| `BPA_MAG` | Firebird 1.5 `BPAMAG.GDB` | `BPA_C`, `BPA_I` | completo |
| `SIA_LOCAL` | arquivos DBF | `SIA_APA`, `SIA_BPI`, `SIA_BPIHST`, `DIM_SIGTAP`, `DIM_MUNICIPIO` | completo |

"Delta" quer dizer enviar só as linhas que mudaram desde a última extração confirmada. O agente
sabe disso porque guarda em `state/delta.db`, para cada linha, a identidade (CPF, CNES, CBO, tipo
de vínculo e SUS) e um hash do conteúdo. Os dois são cifrados (AES-256-GCM determinístico,
`internal/delta/identity.go`) com a chave `secrets/delta_identity.dpapi`: quem copia só o
`delta.db` não lê o CPF. Sem a chave, o agente não abre o estado nem cria outra. Um `delta.db` em
claro, de versão anterior, é cifrado em um arquivo novo na primeira abertura
(`internal/delta/migrate.go`). Só o CNES usa delta; nas outras fontes, `validateRawScope`
(`internal/worker/executor_raw_sources.go`) recusa qualquer modo que não seja completo.

A falha é fechada para o agente inteiro: sem a chave, param também SIHD, BPA e SIA, que não usam
delta. Decisão do dono para a [#858](https://github.com/VINIClUS/CnesData/issues/858); a alternativa era
parar só o CNES e sinalizar a degradação. Motivo (inferido, não registrado): não criar um modo
degradado, com inicialização e sinalização próprias, para um caso que já exige intervenção do
operador ([procedimento](../runbooks/dumpagent-install-windows.md#chave-do-delta-perdida)).

### BPA-Mag

- O driver Go `nakagami/firebirdsql` lê o `BPAMAG.GDB` do Firebird 1.5.
- A tabela real é `S_PRD`. O agente a divide pela coluna `PRD_ORG`: valor `BPI` vira `BPA_I`
  (individualizado); qualquer outro vira `BPA_C` (consolidado). Ver `internal/extractor/bpa.go`.
- No CI, `dump-agent-go-extended.yml` (só manual) usa Firebird 2.5 com esquema BPA sintético
  (`setup_fb25.ps1`, `start_fb25.ps1` e `setup_bpa_db.ps1`, em `apps/dump_agent_go/scripts/ci/`).
- `scripts/fb156_setup.py` e `start_fb15.ps1` (Firebird 1.5) não são usados no CI; servem para
  testes e ferramentas locais.

### SIA

- A biblioteca `LindsayBradford/go-dbf` lê os DBF, com sanitização de texto cp1252. Ver
  `internal/extractor/sia.go`.
- Tabelas lidas: `S_PRD` e `S_APA` (APAC), `S_BPI` e `S_BPIHST` (BPA individualizado, atual e
  histórico), `S_PA` (procedimentos SIGTAP) e `CADMUN` (municípios).
- `S_BPIHST.DBF` ausente vira arquivo vazio; os outros, se pedidos e ausentes, são erro.
- O Parquet em `apps/data_processor/tests/fixtures/sia/edge_golden/` é o contrato entre Go e
  Python. Testes dos dois lados o verificam.

O processamento de cada fonte está em `apps/data_processor/src/data_processor/sources/`; ver
`apps/data_processor/CLAUDE.md`.

## Como o agente resiste a falhas

O agente grava tudo em um diretório de dados: `%PROGRAMDATA%\CnesAgent` no Windows
(`AppDataDir` em `internal/platform/paths.go`). No Linux, é `$XDG_STATE_HOME/cnes-agent` (ou
`~/.local/state/cnes-agent`). `AGENT_APPDATA_DIR` muda a raiz.

| Caminho relativo | Conteúdo |
|---|---|
| `config.yaml` | fontes encontradas por `dumpagent discover` |
| `secrets/` | segredos por fonte, chave da trilha de auditoria e chave da identidade do delta, protegidos por DPAPI no Windows (no Linux, só pelo modo `0600`) |
| `auth/` | certificado e chave do agente (mude com `AGENT_AUTH_DIR`) |
| `queue/outbox.db` | fila persistente de manifests a entregar |
| `queue/raw-spool/` | Parquets à espera de envio (contêm dado pessoal) |
| `state/delta.db` | delta do CNES: identidade (com CPF) e hash de cada linha, cifrados |
| `audit/` | trilha de auditoria assinada |
| `logs/` | logs (mude com `DUMP_LOGS_DIR`) |

- **Fila persistente (outbox):** o manifest de cada extração entra em uma fila bbolt antes do
  envio. Se o agente cair, ele retoma. O manifest sai da fila em três casos: o servidor aceitou;
  o servidor respondeu 409 de tentativa obsoleta (lease ou fence perdidos); ou o servidor pediu
  reenvio completo (resync). Em qualquer outro erro, o envelope fica e a entrega para nele, então
  um envelope sempre recusado segura os seguintes. Envelopes do protocolo antigo (`CompleteJob` e
  `FailJob`) são descartados com o log `outbox_legacy_envelope_discarded`, porque o servidor não
  os aceita mais (`discardLegacyEnvelope` em `internal/worker/drain.go`).
- **Resync não é automático:** depois do pedido de reenvio completo, o agente recusa jobs `DELTA`
  da mesma fonte e competência com `force_full=required`. Isso só acaba quando um operador enfileira
  um job da mesma competência com `cnes_snapshot_mode=FULL` (o padrão) e o servidor o aceita; ver
  [raw-edge-jobs.md](../runbooks/raw-edge-jobs.md).
- **Circuit breaker:** um único disjuntor (`internal/breaker/`) cobre busca de job, upload e envio
  de manifest. Abre após 5 falhas seguidas e testa de novo após cerca de 1 minuto. Contam como
  falha: erro de rede, 5xx e 429. Não contam: 4xx, cancelamento e as respostas do upload, que
  refletem o object store (no upload, só erro de rede conta). O heartbeat do lease fica fora do
  disjuntor.
- **Prazo:** cada chamada à API tem 60 s. O upload raw é a exceção: o prazo total cresce com o
  arquivo (4 minutos mais 1 s a cada 125 000 bytes, teto de 40 minutos). Ele é abortado antes se o
  corpo ficar 60 s sem avançar, ou se a resposta não chegar 3 minutos depois do corpo enviado. O
  abort conta como falha de rede no disjuntor.
- **Espera aleatória (jitter):** aplicada na partida do agente e na renovação do certificado, para
  que muitos agentes não chamem a API ao mesmo tempo.
- **Certificado:** `dumpagent register` registra o agente com mTLS; a renovação automática usa
  `/provision/cert/rotate`.
- **Integridade e auditoria:** o manifest, não o upload, leva o SHA-256 do arquivo. O agente
  confere o hash do arquivo local antes do envio e o do corpo enviado. Cada extração grava, em
  uma trilha JSONL com HMAC, os estágios `extracted`, `uploaded` e, no fim, `committed` ou
  `aborted`. Confira com `dumpagent audit verify`.
- **Diagnóstico:** `dumpagent diagnose` verifica certificado, diretório de auth, outbox e
  diretório de log, com sondas de rede opcionais.

## Rotas da API

O contrato completo é `docs/contracts/openapi.json`, gerado do código e conferido por
`scripts/ci_python_gate.sh`. As tabelas abaixo cobrem todas as rotas, agrupadas por quem chama.

### Registro e identidade do agente

| Rota | Autenticação | Para quê |
|---|---|---|
| `POST /oauth/device_authorization` | nenhuma | inicia o device flow: devolve `device_code`, `user_code` e `verification_uri` |
| `POST /oauth/token` | device code | devolve o access token, ou pendente/negado |
| `POST /api/v1/activate/confirm` | Bearer do usuário + user code | o usuário aprova o agente; o `tenant_id` do corpo só vale após conferir a membership; 400 `user_code_expired` ou `user_code_invalid` (usado ou desconhecido) |
| `POST /provision/cert` | Bearer: access token do device flow + CSR | emite o certificado de cliente |
| `POST /provision/cert/rotate` | mTLS + CSR | renova o certificado |
| `GET /api/v1/agents/whoami` | mTLS | devolve a identidade do certificado; `register` a usa como teste final |

O device flow (RFC 8628) serve para autorizar um aparelho sem digitar senha nele: o agente mostra
um código e uma pessoa o aprova na página `/activate`. Device codes e access tokens desse fluxo
vivem na memória do processo da API. Certificados emitidos e refresh tokens ficam no DynamoDB; ver
[refresh-token-dynamodb.md](../contracts/refresh-token-dynamodb.md).

**Como o mTLS é verificado.** Segundo o código, o proxy (Caddy) prova a posse da chave e
sobrescreve `X-SSL-Client-Cert`. O `central_api` só confia nesse header se ele vier de
`TRUSTED_PROXY_CIDRS`, e revalida cadeia, serial ativo e refresh token
(`apps/central_api/src/central_api/http/agent_auth.py`). O Caddyfile não está neste repositório; a
configuração esperada é `client_auth verify_if_given`. Tenant e agente vêm das extensões
`1.3.6.1.4.1.67386.1.{1,2}` (PEN IANA 67386), em DER UTF8String; ver
[agent-certificate-oids.md](../contracts/agent-certificate-oids.md). O isolamento por tenant está em
[multi-tenancy](../architecture.md#multi-tenancy).

### Jobs raw

Todas exigem mTLS, menos o enqueue, que exige o header `X-Admin-Token`.

| Rota | Para quê |
|---|---|
| `POST /api/v1/admin/raw-jobs/enqueue` | cria os jobs; ver [raw-edge-jobs.md](../runbooks/raw-edge-jobs.md) |
| `GET /api/v1/edge/jobs/next` | entrega o próximo job do tenant (204 se não há trabalho) |
| `POST /api/v1/edge/jobs/{job_id}/heartbeat` | renova o lease, a posse temporária do job |
| `PUT /api/v1/edge/jobs/{job_id}/raw-object` | recebe o arquivo Parquet |
| `POST /api/v1/edge/raw-manifests` | publica o manifest que fecha o job |

### Dashboard e serviços

| Rota | Para quê |
|---|---|
| `GET /api/v1/dashboard/auth/me` | identidade do usuário autenticado (sem tenants) |
| `GET /api/v1/dashboard/memberships` | tenants a que o usuário tem acesso, com papel e município |
| `GET /api/v1/dashboard/access-requests` | pedidos de acesso ao município, pendentes ou decididos, em páginas (cada página lê o conjunto inteiro, custo aceito para o volume esperado); só `gestor` |
| `POST /api/v1/dashboard/access-requests/{request_id}/decision` | o `gestor` aprova (cria a membership `viewer`) ou rejeita; a transação confere que ele ainda é `gestor` |
| `POST /api/v1/access-requests` | usuário autenticado pede acesso a um município; não exige membership |
| `GET /api/v1/access-requests/mine` | pedidos do próprio usuário |
| `GET /api/v1/dashboard/serving/{dataset_name}/{document_name}` | documento de serving do pointer `current` |
| `GET /api/v1/dashboard/competences?dataset=` | publicação vigente de cada competência; dataset padrão `cnes` |
| `GET /api/v1/dashboard/runs?limit=` | últimas execuções (20 por padrão, até 50), com volume por fonte e códigos de erro |
| `GET /api/v1/dashboard/sources?competencia=` | último recebimento de cada fonte do catálogo e agentes do tenant |
| `/api/v1/billing/*` | contas, tenants, checkout, portal, status e webhook do Stripe |
| `POST /api/v1/admin/billing/{billing_account_id}/revoke` | revoga uma conta; usa o Bearer do usuário, não o `X-Admin-Token` |
| `POST /api/v1/public/leads` | formulário público de contato, sem autenticação |
| `GET /api/v1/system/health` | saúde simples do processo |
| `GET /health/ready` | prontidão: 200 só se o STS da AWS responde; fora do OpenAPI |

As três leituras acima seguem o entitlement e a retenção do serving. Em `competences` e `runs`, o
item vencido some sem aviso, e a lista pode vir vazia com 200. Em `sources`, a fonte vencida fica
`present`, sem detalhes; todas vencidas, 403. Quatro campos têm limite que o nome não mostra:

- `received_at` é o `created_at` do manifesto raw, pelo relógio do agente, e decide a retenção de
  `sources`. A hora em que o servidor aceitou o envio não fica em um item do tenant.
- `rows` da fonte é null se o último envio é delta: o manifesto conta só as linhas alteradas.
- `duration_seconds` vai da criação da run à publicação, então inclui a espera por fontes.
- `version` do agente é null enquanto o control plane guardar `unknown`, o valor do registro.

O dashboard se autentica com Bearer; o webhook do Stripe, pela assinatura da mensagem. Fora do
modo `stripe`, o billing responde 404 `billing_disabled`. A exceção é
`GET /api/v1/billing/status`, que responde normalmente e informa o modo desligado.

O acesso a um tenant vem só de memberships (`MEMBERSHIP` no control plane); ver
[dashboard-membership-grant.md](../runbooks/dashboard-membership-grant.md). O pedido de acesso cita
o município no corpo, mas só o endereça: o acesso nasce da membership criada na aprovação. Ao criar
e ao decidir, a API consulta o `userinfo` do emissor OIDC com o token da requisição e guarda nome e
e-mail verificado, sem prazo de exclusão; se a consulta falhar, grava nulo e segue. Ver
[o que fica guardado](../runbooks/dashboard-membership-grant.md#o-que-fica-guardado). Os
pedidos antigos em SQL, `/dashboard/tenants`, status e execuções de agentes e o audit log em SQL foram aposentados no
MIG-014. Ações do dashboard viram log estruturado. Leads públicos ficam no DynamoDB.

## Fixtures

Fixtures são dados de teste versionados. Os binários de `firebird/` usam git-lfs (padrões em
`.gitattributes`); os de `data-plane/` ficam no git comum.

| Caminho | Conteúdo |
|---|---|
| `docs/fixtures/firebird/` | Firebird 1.5.6 (cliente embutido e servidor, x86) e servidor 2.5.9 (x64), em zip; ver [README](../fixtures/firebird/README.md) |
| `docs/fixtures/data-plane/` | Parquet e JSON de referência do contrato raw → serving |
| `docs/fixtures/reference-data/` | CSVs mínimos de CBO, CID-10, IBGE e SIGTAP; ver [README](../fixtures/reference-data/README.md) |

Em um clone novo:

```bash
git lfs pull
python scripts/fb156_setup.py   # extrai o cliente Firebird 1.5.6 em .cache/
```

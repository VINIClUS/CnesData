# Governança: o que bloqueia um merge e quem roda o quê

Esta página diz quais verificações o GitHub exige antes do merge, quais só avisam, e como
tratamos achados de segurança aceitos. Leia quando um PR ficar bloqueado, quando for mexer em um
workflow ou quando precisar suprimir um achado do Sonar ou do Trivy. Os gates em si estão em
[quality.md](../quality.md).

## Proteção de `develop` e `main`

A proteção usa rulesets do GitHub, não a proteção de branch clássica. O estado abaixo foi lido
em 2026-12-23. Para reler:

```bash
gh api repos/VINIClUS/CnesData/rules/branches/develop
gh api repos/VINIClUS/CnesData/rules/branches/main
```

Os checks exigidos são os mesmos nas duas branches:

| Check exigido | Workflow | Ruleset |
|---|---|---|
| `lint-test-coverage` | `ci.yml` | `required-checks-long-lived` |
| `sonar` | `sonar.yml` | `required-checks-long-lived` |
| `dependencies`, `config` | `trivy.yml` | `required-checks-long-lived` |
| `image (central_api)`, `image (data_processor)`, `image (web_dashboard)` | `trivy.yml` | `required-checks-long-lived` |
| `production-runtime-acceptance` | `production-runtime.yml` | `production-runtime-acceptance-<branch>` |
| `opentofu-native` | `infra-native.yml` | `production-runtime-acceptance-<branch>` |

- **Não é estrito:** a branch do PR não precisa estar atualizada com o destino. Um check
  instável bloqueia todos os PRs para as duas branches.
- **Bypass:** um papel de administração do repositório e quatro GitHub Apps podem ignorar as
  regras.
- **PR obrigatório, sem revisor obrigatório:** `required_approving_review_count` é 0 e
  `require_code_owner_review` é falso. O arquivo `.github/CODEOWNERS` existe, mas o ruleset não
  exige a aprovação dele.
- **Histórico linear e sem force-push:** `required_linear_history` e `non_fast_forward`, no
  ruleset `default`, que vale para todas as branches.

### Por que check exigido não tem filtro de caminho

Se um check exigido vem de um workflow com `paths:` no gatilho, um PR que não casa com o filtro
nunca recebe o resultado e fica pendente para sempre. Por isso os cinco workflows da tabela
rodam em todo PR para `develop` e `main`. `ci.yml`, `sonar.yml`, `trivy.yml` e
`production-runtime.yml` também não filtram caminhos no `push`; só `infra-native.yml` filtra. No
PR, os jobs do `infra-native.yml` sempre iniciam e decidem no passo "Detect infrastructure
changes" se há trabalho.

## Workflows Python além do `ci.yml`

`.github/workflows/python-quality.yml` tem oito jobs. O gatilho de PR filtra caminhos (pacotes,
apps Python, `tests/` e alguns arquivos), e nenhum dos jobs é check exigido. Os testes de
`race`, `chaos` e `negative` que não pedem emulador também rodam no `lint-test-coverage`, na fase
`root` de `scripts/ci_python_gate.sh`; lá, uma falha bloqueia o merge. Parte dos testes com
emulador também bloqueia, pelo check `production-runtime-acceptance`: ele depende de um job de
`production-runtime.yml` que roda `tests/integration/aws` (`dynamodb_local and s3_integration`) e
`tests/integration/floci`.

| Job | O que roda | Quando |
|---|---|---|
| `race` | corridas de cota, reserva de checkout, projeção de entitlement, eventos do Stripe fora de ordem e contexto de tenant | PR e agenda |
| `chaos` | injeção de falha em control plane, object store e billing (Stripe simulado) | PR e agenda |
| `negative` | entradas inválidas (CPF, CNS, competência, tenant), mais guardas do repositório: billing desligado sem rede e configuração de base | PR e agenda |
| `chaos-infra` | falhas do Stripe e do DynamoDB na projeção do billing (`tests/chaos/test_stripe_projection_failures.py`) | agenda, manual ou label `run-chaos` (vale a partir do próximo push do PR) |
| `aws-runtime-integration` | adapters AWS contra emuladores, incluindo billing e auth do agente | PR e agenda |
| `floci-integration` | adapters contra o emulador Floci | PR e agenda |
| `billing-acceptance` | matriz de aceitação do billing, sem rede do Stripe | PR e agenda |
| `phase2-adapter-conformance` | conformidade dos adapters | agenda ou manual |

**O `chaos-infra` hoje não exercita nada.** O job não sobe o DynamoDB Local de que os testes
precisam, então eles são pulados e o job passa. Quem os roda é `aws-runtime-integration`, que
falha se algum for pulado; mas ele fica no mesmo workflow, desativado (veja abaixo).

A guarda de que só o serviço de autorização cria run
(`tests/negative/test_no_direct_run_creation.py`) não tem a marca `negative`: roda no
`lint-test-coverage`, não no job `negative`.

Os checks pesados noturnos ficam em `quality-nightly.yml`; ver [quality.md](../quality.md).

**Workflow no repositório não significa workflow ligado.** Em 2026-12-23, `python-quality`,
`dump-agent-go`, `dump-agent-go-quality`, `shadow-e2e`, `stripe-billing-e2e` e os dois do Claude
estavam desativados manualmente no GitHub. Confira o estado atual com:

```bash
gh workflow list --all --repo VINIClUS/CnesData
```

### Labels de violação

`scripts/flag_quality_violation.py` aplica uma label no PR quando um desses testes falha:

| Label | Origem |
|---|---|
| `needs-quality-review` | `race` ou os checks pesados de `quality-nightly.yml` |
| `needs-chaos-review` | `chaos` e `chaos-infra` (provável erro de desenho) |
| `needs-security-review` | `negative` (provável erro no tratamento de entrada) |

As labels só informam: quem bloqueia é o check exigido, nunca a label.

## Sonar

O `sonar` analisa todo PR para `develop` e `main`, e todo `push` em `develop`. Não roda em `push`
no `main`. O workflow não registra o motivo; o provável é que o `main` recebe a mesma tree já
analisada no `develop`. A branch primária no SonarCloud é `develop`, do tipo longo, e é ela que
tem quality gate próprio.

- O job espera o veredito com `sonar.qualitygate.wait=true`; gate vermelho deixa o check vermelho.
- Disparo manual comum só é aceito em `develop` (job `dispatch-ref-guard`).
- O job `sonar-admin` foi feito para uma única operação, trocar a branch primária de `main` para
  `develop`. Só roda com `align_primary_branch=true`.
- Se a espera pelo gate falhar com "Not authorized or project not found", confira o tipo da
  branch antes do token. Uma branch do tipo curto não tem quality gate, e o Sonar responde com
  essa mensagem enganosa. Foi o que aconteceu quando `develop` ainda era do tipo curto.

`sonar`, `dependencies` e `config` só passaram a ser exigidos depois de uma limpeza: antes, o
`main` carregava 69 achados abertos de confiabilidade e segurança, todos contados como código novo
(janela de 30 dias). Eles foram corrigidos ou registrados na baseline abaixo. O PR #194 confirmou
nota 1 nas duas métricas, e os PRs de prova #197 e #198, fechados sem merge, confirmaram que uma
regressão real reprova o gate.

## Baseline de segurança

Achado que é falso positivo ou restrição externa documentada fica registrado em arquivo
versionado, com justificativa e data de revisão. Nunca excluímos um diretório inteiro para calar
um achado.

| Arquivo | Usado por | Escopo de cada entrada |
|---|---|---|
| `sonar-project.properties` (`sonar.issue.ignore.multicriteria`) | `sonar` | regra + caminho; justificativa e data em comentário |
| `.trivyignore` | jobs `dependencies` e `image`; scan do build no Jenkins | uma linha por ID; `exp:` opcional; motivo e revisão no comentário |
| `.trivyignore.yaml` | job `config` | ID, com `paths` e `expired_at` quando couber; motivo em `statement` |

As datas de revisão variam por entrada; leia a do próprio arquivo. Criar uma entrada ou alargar
uma existente é mudança revisável em PR.

No OpenTofu há também exceções no próprio recurso, em comentário
`#trivy:ignore:<ID>:exp:<data>`. Não suprima achados por nenhum outro caminho.

## Trivy: por que a imagem é reconstruída a cada execução

O job `image` constrói as três imagens com cache do GitHub Actions
(`cache-from`/`cache-to: type=gha,scope=<app>`) e depois as escaneia. O Docker reaproveita uma
camada `RUN` enquanto o comando dela não muda. Sem cuidado, a camada de `apt-get upgrade` ou
`apk upgrade` ficaria congelada nos pacotes do primeiro build.

O passo "OS patch level" evita isso: passa ao Dockerfile o argumento `OS_PATCH_LEVEL`, formado
por data, `GITHUB_RUN_ID` e número da tentativa. O valor muda a cada execução, não uma vez por
dia, porque a base de vulnerabilidades é atualizada ao longo do dia. A camada de atualização e as
seguintes são refeitas; os estágios caros (`uv build`, `bun run build`) continuam no cache.

O build do Jenkins usa `<data>-jenkins-<build>` e escaneia por digest a imagem que publicou
(`deploy/ci/build.sh scan`). Assim, a imagem escaneada é a mesma que vai para a release.

O `trivy.yml` também tem o job `secret-scan`, que procura segredos no repositório e não é exigido
pelo ruleset. O workflow roda ainda toda segunda-feira.

## Runners

Não há runner self-hosted desde 2026-12-14. Todo job do GitHub Actions roda em runner hospedado
(`ubuntu-latest`, `ubuntu-24.04` ou `windows-latest`), sem credencial de SSH ou de deploy.

Build de imagem, promoção para produção e release do agente de borda rodam no Jenkins, só a
partir de `develop` e `main`; ver [Deploy target](../architecture.md#deploy-target).

# ADR 0006: Monorepo com núcleo modular compartilhado ("monólito modular")

Este registro explica como o código está dividido e quem pode importar quem. Leia antes de criar
um app ou pacote, mover código entre eles ou pensar em separar um serviço.

## Status e data

Aceita. O workspace do `uv` (vários pacotes Python resolvidos juntos) nasceu no
[commit f9f516261](https://github.com/VINIClUS/CnesData/commit/f9f516261), de 2026-04-13. As
fronteiras de import foram travadas no
[PR #746](https://github.com/VINIClUS/CnesData/pull/746), de 2026-12-19.

## Contexto

O repositório reúne pacotes Python, três apps Python, um dashboard web e um agente em Go que roda
no município. Os dois últimos ficam fora do workspace do `uv`.

### O termo descreve o que existe?

"Monólito modular" não aparecia no repositório antes destes ADRs. O nome descreve bem só uma
parte: os três apps Python dividem código e camadas, com fronteiras travadas, e recebem o nome da
tabela DynamoDB pela mesma variável, `AWS_CONTROL_PLANE_TABLE`.

Não descreve o conjunto. Um monólito modular costuma ser um único artefato de deploy. Aqui, segundo
o código, há imagens separadas para `central_api` e `data_processor`, um dashboard estático (SPA,
aplicação de página única) e um binário Go. Também não são microsserviços com banco próprio.

Um nome mais exato é: monorepo com núcleo de domínio modular e poucos processos implantados
separadamente.

A antiga CLI monolítica, cuja remoção está em [project-context.md](../project-context.md), é
outro assunto.

## Decisão

- Um só repositório.
- Camadas, de baixo para cima: `cnes_contracts`, `cnes_domain`, `cnes_infra` e os apps. Cada
  camada pode importar qualquer uma abaixo, nunca uma acima.
- Os apps Python não importam uns aos outros.
- O dashboard e o agente falam com a `central_api` por HTTP.
- O dashboard também fala direto com o Cognito (serviço de login da AWS), em
  `apps/web_dashboard/src/auth/oidcSettings.ts`. E baixa o documento de serving (o dado já
  materializado) por URL assinada (endereço temporário com assinatura): `downloadSigned`, em
  `useServingOverview.ts`.

O diagrama mostra o HTTP entre os apps e as dependências entre camadas, sem o Cognito e a URL
assinada.

```mermaid
flowchart TD
    web[web_dashboard] -- HTTP --> api[central_api]
    go[dump_agent_go] -- HTTP --> api
    api --> infra[cnes_infra]
    proc[data_processor] --> infra
    bill[billing_worker] --> infra
    infra --> domain[cnes_domain]
    domain --> contracts[cnes_contracts]
```

## Motivo (inferido, não registrado)

O commit de abril e os documentos da época
([PR #19](https://github.com/VINIClUS/CnesData/pull/19)) descrevem a estrutura sem justificá-la.
O [PR #746](https://github.com/VINIClUS/CnesData/pull/746) diz que trava as fronteiras, não por
que o repositório é um só. Não achamos comparação com repositórios separados.

O motivo original, de abril, fica em aberto: naquele commit só havia três apps e dois pacotes, e
nada nele aponta a razão. O que inferimos é o que hoje sustenta manter o monorepo. Há um contrato
compartilhado entre os pacotes Python, `cnes_contracts`. E API, processor e dashboard são
publicados juntos, a partir da mesma árvore do git (o conteúdo exato de um commit). As duas coisas
são posteriores à criação do workspace.

## Consequências

### Boas

- [.importlinter](../../.importlinter) define os contratos `camadas`, `apps-independentes`,
  `dominio-sem-infra` e `contratos-sem-interno`. Quem os roda é o script
  [20-import-linter.sh](../../scripts/quality/checks.d/20-import-linter.sh).
- No dashboard, a regra `import-x/no-restricted-paths` em
  [eslint.config.js](../../apps/web_dashboard/eslint.config.js) limita imports entre pastas.
- No agente, a regra `depguard` em
  [.golangci.yml](../../apps/dump_agent_go/.golangci.yml) limita imports entre pacotes Go e diz
  onde cada biblioteca (Firebird, Parquet, DBF) pode ser usada.
- Uma mudança de contrato e seus consumidores cabem em um único PR.
- Segundo o código, [build.sh](../../deploy/ci/build.sh) publica uma release por árvore, com as
  duas imagens e o dashboard.

### Ruins

- A tabela e os adapters compartilhados acoplam API, processor e billing. Mudar o formato de uma
  chave exige compatibilidade entre versões.
- API, processor e dashboard entram na mesma release, mesmo quando só um mudou.
- O agente Go não importa os contratos Python. A paridade depende do cliente gerado a partir do
  OpenAPI (descrição da API, em [docs/contracts](../contracts/openapi.json)) e de fixtures
  (arquivos de teste) compartilhadas.
- Alguns testes em `tests/` cruzam apps, e o `.importlinter` só cobre o código de produção.
- `billing_worker` não tem Dockerfile próprio, e as imagens da API e do processor copiam só o
  `pyproject.toml` dele. Seu [CLAUDE.md](../../apps/billing_worker/CLAUDE.md) fala em execução
  agendada, mas não achamos neste repositório quem o empacota ou agenda.

## Fontes

- [Commit f9f516261](https://github.com/VINIClUS/CnesData/commit/f9f516261)
- PRs [#19](https://github.com/VINIClUS/CnesData/pull/19) e
  [#746](https://github.com/VINIClUS/CnesData/pull/746)
- [.importlinter](../../.importlinter) e [pyproject.toml](../../pyproject.toml)
- [project-context.md](../project-context.md)
- [Acoplamento entre componentes](../architecture/coupling.md)

# Plano: issues abertas, três auditorias e merge

> Executado em 2026-12-31 e 2027-01-01. Esta seção registra o resultado; o plano original vem depois.

## Resultado

Cada PR foi auditado por um agente sem o contexto do autor. Exceções: #861 e #862, mergeados só com CI e
Codex, e o último ajuste de runbook do #876, feito depois da auditoria.

| Issue | PR | Estado |
|---|---|---|
| #844, #845 | #890, #879 | Concluídas |
| #853, #858 | #868, #876 | Concluídas |
| #856, #857 | #880 | Concluídas; não houve teste de corrida simultânea entre versões |
| #859, #860 | #869, #867 | Concluídas |
| #854 | #877 | Aberta: falta rodar o probe na AWS real |
| #855 | #876 | Aberta: falta conta do serviço, antivírus e procedimentos em Windows real |
| #846 | #887 | Aberta: o PR espera permissão da role do Jenkins |
| #725 | #881 | Aberta: neste ciclo, só o item de `deploy/aws/raw` foi feito |

**Auditorias:** viraram correção as issues #863 (#883), #864 (#882), #870 (#878), #871 (#885),
#872 (#888), #873 (#886) e #874 (#889 e #893). Dependem do dono: #865, #866 e #875.
As revisões abriram também #884, #891 e #892.

## O que mudou em relação ao plano

- As sessões filhas do Orca não iniciaram, e as frentes rodaram como subagentes em worktrees próprios.
- **#844:** verificar o destino antes da origem não bastava, porque os manifests também ficam em `tmp/`.
  O fallback usa o `run-manifest.json` e só entra quando a origem não existe.
- **#846:** um alarme próprio passaria do teto de custo. O #887 amplia o filtro `processor-degraded`.
- **Slop:** parte do catálogo está protegida pela decisão da #756 e foi para a #875.
- **Custo:** foram descartados ou adiados o gate duplicado do Sonar, a minificação do release estático,
  o intervalo de consulta do agente, a regravação do registro dele, a divisão de rotas, o cache da cadeia
  delta e o N+1 de memberships.


## Context

Há 12 issues abertas, quase todas achadas nas revisões dos PRs #833 a #849, e um PR aberto (#861).
O pedido é implementar as issues, abrir os PRs, acompanhá-los até o merge e auditar o código em três
frentes: gargalo de computação, slop, e custo e tempo de espera. Eu coordeno. O trabalho roda em
sessões filhas, e cada revisão roda em uma sessão sem o contexto de quem escreveu.

**Resultado esperado:** #844, #845, #846, #853, #856, #857, #858, #859 e #860 fechadas. #854 e #855 só
fecham com evidência real. #725 continua aberta, com os itens de operação que são seus.

## Decisões já tomadas

| Issue | Decisão |
|---|---|
| #859 | Só prevenção: recusar competência futura na entrada |
| #857 | Aceitar os dois pontos; registrar a decisão e fechar |
| #858 | Falha fechada para o agente inteiro; documentar o registro corrompido |
| #860 | Apagar a CLI (opção B); a biblioteca fica. Escolha minha, ainda não perguntada |
| Auditorias | Corrigir os achados confirmados de baixo risco; contrato, schema ou infra vira só issue |
| #854 | Autorizado a rodar na AWS real, com a credencial disponível nesta máquina |

## Fase 0: preparação

1. Conferir os checks do #861 e mergeá-lo primeiro. Segundo o PR, sem ele o próximo promote volta a
   quebrar o upload raw em produção.
2. Versionar este plano em `docs/superpowers/plans/2026-12-31-issues-e-auditorias-plan.md`
   (`git add -f`), com a entrada em `docs/README.md`.
3. Criar o Run do Orca (`orca orchestration run-create`).

## Fase 1: issues, em quatro frentes

Cada frente é um worker do Orca em worktree próprio (`--worktree new-child`), com base em
`origin/develop`. Cada linha da tabela é um PR. Todo bug começa pelo teste que falha.

| Frente | PR | Mudança | Arquivos principais |
|---|---|---|---|
| A: agente Go | #853 | Helper de rename durável: `fsync` do diretório no Linux e `MoveFileEx` com `WRITE_THROUGH` no Windows (`x/sys` já está no `go.mod`). Usar em `Store.Save` e `migrateIdentity`, propagando a falha | `internal/secrets/store.go:78`, `internal/delta/migrate.go:63`; referência: `syncDirectory` em `internal/upload/put.go:161` |
| A | #858 e #855 | Runbook do registro corrompido (`delta_record=unauthenticated` ou `unsealed`) e decisão registrada. Testes `integration && windows` de DPAPI, DACL, migração, rename com arquivo aberto e reabertura | `docs/runbooks/dumpagent-install-windows.md`, `internal/{secrets,delta}` |
| B: publicação | #844 | `_promote` verifica antes o destino com `stat` (que recalcula o sha256) e só lê a origem se ele não existir | `apps/data_processor/src/data_processor/orchestration/publisher.py:111` |
| B | #845 | Releitura consistente do item: índice obsoleto continua ignorado em silêncio; evento não canônico gera log e entra em `unreadable` | `control_plane_store/dynamodb_publication.py:302-362`, `cnes_domain/outbox/dispatcher.py:35-40` |
| B, após #845 | #846 | Filtro e alarme no padrão de `processor-degraded`, manifesto de custo (25 para 26 alarmes) e runbook | `infra/opentofu/modules/observability/{main.tf,cost-manifest.json}`, `tests/production/infra/` |
| C: orquestração | #859 | Recusar competência maior que o mês corrente em `America/Sao_Paulo`, com erro 4xx explícito | `apps/central_api/src/central_api/services/raw_enqueue.py:36` |
| C | #856 e #857 | Teste no DynamoDB Local com o código anterior ao #837 e o atual na mesma tabela, incluindo o rollback. Decisão do #857 em `run-saga.md` | `environment_gate/`, `dynamodb_gate_updates.py`, `docs/architecture/run-saga.md:177` |
| D: AWS e limpeza | #854 | Transação sobre `SEMAPHORE` e `ATTEMPTS`, em dois statements | `tests/integration/aws_capability/{_leadingkeys_probe,_matrix_policies}.py` |
| D | #860 | Apagar a CLI, o teste, a entrada da baseline e o trecho do `.env.example` | `scripts/compare_cnes_data_plane_cli.py` |
| D | #725, parcial | Revisar o `.trivyignore`. Se nada usar `deploy/aws/raw`, apagar o diretório. AWS-0132 vence em 2027-01-11 e, sem isso, o check obrigatório `config` passa a falhar | `.trivyignore`, `deploy/aws/raw` |

## Fase 2: auditorias

As três rodam em sessões limpas, só leitura, sobre o mesmo commit do `develop`. Começam quando houver
vaga, sem esperar o fim da Fase 1.

| Auditoria | O que procura | Evidência exigida |
|---|---|---|
| Gargalo de computação | Laços por linha, cópias, `collect` repetido, hash ou parse refeito, memória | Medição antes, com `tests/perf/micro` ou script de perfil |
| Slop | Código morto, wrapper sem função, abstração de um só uso, teste que não testa, comentário e doc redundantes | `caminho:linha` e busca de referências |
| Custo e espera | Idas repetidas ao DynamoDB e S3, N+1, falta de batch ou cache, payload grande na API e no dashboard, espera serial | Contagem de chamadas ou bytes por operação |

1. Cada auditor entrega um catálogo com local, evidência, ganho e risco.
2. **Uma segunda sessão limpa recebe só o local e a alegação, e tenta provar que o código é
   necessário** ou que o ganho não existe. Procura chamadores, ADRs, contratos, testes, uso dinâmico
   e histórico do git. Na dúvida, o código fica.
3. Achado confirmado e de baixo risco vira issue e PR, agrupado por módulo.
4. Achado que muda contrato, schema, IAM ou infra vira só issue.
5. Cache novo exige chave com tenant, prazo de validade e teste de isolamento.

## Ciclo de cada PR

1. O worker usa `explorer` para localizar, `fixer` para corrigir e `checker` para revisar.
2. Roda a verificação do `CLAUDE.md` e abre o PR para `develop`, em português, com `Closes #N` só se o
   aceite estiver completo.
3. **Uma sessão limpa audita o diff**, sem o relato do autor. Achado válido volta ao mesmo worker.
4. Acompanho CI, Sonar, Trivy e comentários até tudo ficar verde. Falha de gate segue a skill
   `quality-gates`; não atualizo baseline para esconder problema.
5. Merge por squash, um PR por vez, sem contornar check obrigatório. PR com arquivo em comum é
   atualizado sobre o `develop` antes.
6. Achado fora do escopo vira issue nova, não entra no PR.

## Limites

- Até 4 workers ao mesmo tempo, porque a máquina tem 4 CPUs e 15 GB livres em disco. Suítes pesadas
  rodam uma por vez. Removo só os worktrees que eu criar, depois do merge.
- Não leio diretamente arquivos com mais de 200 linhas; os agentes leem e resumem.
- Sem merge no `main`, promote, `tofu apply` ou release do agente. O alarme do #846 só passa a existir
  na AWS quando você aplicar a infra.
- **#854:** o runbook exige sessão temporária da role `cnesdata-cap-operator-*`, e não encontrei
  `~/.aws` nesta máquina. Se a credencial não estiver no ambiente, mergeio o código, deixo o comando
  pronto na issue e ela fica aberta. Não crio roles de operador nem uso outra credencial.
- **#855:** disparo o `dump-agent-go-extended.yml` no runner Windows do GitHub. O que ele não provar,
  como a conta real do serviço ou o antivírus, fica marcado como não validado, e a issue fica aberta.
- **#725:** Stripe, KMS, CRL e certificado ficam com você.

## Verificação

- **Por PR:** `ruff check`, `ruff format --check`, `pyright`, `pytest` do escopo e `run_checks.sh
  checks.d`; em Go, `go vet`, `go test -race` e build para Windows; em infra, a suíte nativa.
- **Bugs:** a regressão falha sem a correção e passa com ela, com as duas saídas no PR.
- **#856:** execução no DynamoDB Local, sem permit liberado cedo nem devolução em dobro.
- **Desempenho:** a mesma medição antes e depois. Sem ganho medido, a mudança não entra.
- **No fim:** CI completa verde no `develop` após o último merge, issues conferidas uma a uma e
  `docs/roadmap.md` atualizado.
- **Relatório final:** PRs mergeados, achados confirmados e refutados, e o que ficou aberto e por quê.

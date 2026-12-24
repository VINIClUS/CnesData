# Contratos, provas, mutação e fuzz

Esta página explica as verificações que vão além de teste de exemplo e de lint. Leia ao mexer em
transições de estado, na reconstrução de deltas, no gate de ambiente, no livro de cota ou quando um
check de `nightly.d` falhar. Quando usar cada nível está na escada de
[quality.md](../quality.md#escada-de-escalonamento).

| Técnica | O que responde | Onde roda |
|---|---|---|
| Contrato (`icontract`) | a função pura cumpre o que promete, inclusive em produção? | runtime e suíte |
| CrossHair | existe entrada que viola o contrato? (busca simbólica) | `nightly.d/70` |
| Lean 4 | a regra de compactação de deltas vale para qualquer entrada? (prova) | `nightly.d/65` |
| TLA+ | alguma ordem de eventos concorrentes quebra o protocolo? (busca exaustiva) | `nightly.d/60` |
| Mutação | se o código for estragado, algum teste percebe? | `nightly.d/30` |
| Fuzz de API | a API responde como documentado a entradas geradas? | `checks.d/50`, `nightly.d/45` |
| Diferencial | implementações diferentes da mesma regra concordam? | `checks.d/45`, `nightly.d/71` |

## Contratos e CrossHair

- Pré e pós-condições `icontract` nas funções puras escalares de `competencia`, `validators`,
  `control_plane/ids`, `control_plane/transitions` e `control_plane/dispatch_identity`. Valem
  em runtime, então a suíte também as exercita.
- `nightly.d/70-crosshair.sh` roda `crosshair check --report_all` em cada alvo de `TARGETS`
  (`scripts/quality/adapters/crosshair.py`), com `CROSSHAIR_BUDGET` segundos de CPU por
  condição (inteiro de 1 a 600, padrão 20). Chave `path::crosshair::função`, uma ocorrência
  por contraexemplo, inclusive a linha `:0: error:` de função com `lru_cache`; baseline vazia.
- Antes de checar os alvos, o script confirma que o CrossHair acha um contrato violado de
  propósito. O check termina com rc=2 em caso de: quebra; estouro do tempo de parede; alvo listado
  que deixou de ser analisável; contrato analisável fora das listas; orçamento inválido; ou
  `Unable to meet precondition` (nenhum caminho chegou às pós-condições). O teste
  `tests/quality/test_crosshair_contracts.py` confere no `checks.d/00` que todo alvo segue
  analisável.
- As property tests escalares rodam no backend `hypothesis-crosshair`
  (`HYPOTHESIS_PROFILE=crosshair`).
- O CrossHair verifica de fato (`TARGETS`; cada um acha uma semente própria a 20 s de CPU
  por condição):
  `quinto_dia_util`, `sexto_dia_util`, `validate_competencia`, `require_competencia`,
  `_legal_job_edge`, `_legal_run_edge` e `_legal_unit_edge`.
- Só em runtime (`RUNTIME_ONLY`, fora do nightly; o CrossHair não acha a semente no
  orçamento): `validate_cpf`, `validate_cns`, `janela_valida`, `require_dispatch_id` e
  `run_dependency_key`. Os contratos seguem ativos em runtime.
- Custo do contrato ativo (melhor de 5, auditoria do #775): `require_competencia` 0,29→4,74 µs,
  `require_dispatch_id` 0,42→6,47 µs, `run_dependency_key` 2,90→14,17 µs, `Run.model_validate`
  10,2→17,2 µs, `transition_run` 16,3→29,8 µs, `transition_job` 18,7→34,5 µs, import +33 ms;
  fica ativo, pequeno diante do I/O do DynamoDB.
- Exceção à regra de função privada sem docstring: uma linha `:raises X:` (Sphinx) na
  implementação de alvo de `TARGETS` que levanta por desenho. É o único formato de exceção
  esperada que o CrossHair lê; sem ela, toda entrada inválida vira contraexemplo.

## Modelo Lean do CDC

`formal/lean/CdcDelta` (toolchain em `lean-toolchain`, sem dependências) modela
`reconstruct_from_deltas` e a guarda `delta_identity_repeated` do `normalize_cnes_local`.
`tests/formal/test_lean_vectors.py` roda `tests/fixtures/lean_vectors/cdc_delta.json` contra o
Python, sem Lean.

- Provado: `apply(apply(s,d1),d2) = apply(s, compact(d1,d2))` para qualquer estado e delta, com
  `compact(d1,d2)` = linhas de `d1` cuja chave `d2` não toca, seguidas de `d2`; `D` vence no
  mesmo delta; o último `I`/`U` vence se a chave não tem `D` nele.
- Se a base tem chaves únicas, a saída também tem. Identidade repetida na base e não tocada pelo
  delta é preservada.
- `d1 ++ d2` não compacta: o `D` de `d1` venceria o `I` de `d2`.
- A guarda não se compõe: `D k` e depois `I k` passa delta a delta, e o delta compactado
  (`I k` sobre base com `k`) é recusado.
- Na CNES_LOCAL a guarda recusa identidade repetida no delta; `D` vence e último vence só
  decidem em BPA e SIHD, que não têm a guarda.
- Fora do modelo: canonicalização, valores de `_op` além de `I`/`U`/`D` e colunas diferentes
  entre base e delta. A chave junta as colunas com `\x1f`, como o Python.
- `nightly.d/65-lean.sh` instala o elan (release pinado por sha256) se faltar, roda
  `lake build --wfail`, aceita só os axiomas padrão (`propext`, `Classical.choice`,
  `Quot.sound`) e falha se os vetores regenerados diferirem dos versionados.

## Modelos TLA+ do control plane

TLA+ descreve um protocolo como estados e passos possíveis; o TLC, seu verificador, percorre todas
as ordens de execução de um cenário pequeno. Os modelos ficam em `formal/control_plane/`:

| Modelo | O que cobre | Garantias verificadas |
|---|---|---|
| `RunLifecycle` | posse (lease) e ciclo de vida de jobs, runs e units | dono antigo não grava, lease vivo não é tomado, estado final não muda |
| `DispatchBind` | ligação entre o run e a execução que o processa, no início feito pelo `data_processor` | perder a corrida do bind não cancela um run saudável, nada é gravado após o cancelamento |
| `Outbox` | entrega de eventos com mais de um entregador | evento marcado como entregue teve efeito; o envio pode se repetir, mas o efeito não, porque o destino é idempotente |

- `nightly.d/60-tlc.sh` exige que o modelo base passe e que cada `*Mutant*` falhe exatamente com a
  violação da linha `\* expect` do seu `.cfg`. Um mutante desliga uma proteção e prova que ela é
  necessária. Os `*MutantReachability*` não têm defeito: provam que o cenário é de fato alcançado.
- `DispatchBindMutantPreFix413` reproduz a corrida corrigida na #413.
- `DispatchBind` não cobre a compensação da `central_api`, que inicia a primeira wave: se um
  passo falha depois do início, ela compensa sem conferir e pode cancelar uma execução saudável
  ([#810](https://github.com/VINIClUS/CnesData/issues/810)). Ver
  [run-saga.md](../architecture/run-saga.md).
- As invariantes, com a guarda de cada uma no código, e o que nenhum modelo cobre estão em
  [estados da run](../architecture/run-states.md#invariantes-e-provas).
- Só segurança é verificada ("nada de ruim acontece"); não há prova de progresso. O que cada modelo
  deixa de fora está no comentário do topo do `.tla`.
- O elo com o código é `tests/formal/test_tla_conformance.py`, na suíte rápida: as tabelas de
  transição e os estados canceláveis de unit de `RunLifecycle` precisam ser iguais aos do Python.
  `DispatchBind` e `Outbox` não têm essa conferência.
- `scripts/quality/tlc.sh` baixa o TLC em versão pinada por sha256 (cache em `TLA_CACHE`, padrão
  `~/.cache/tla`). Exige Java; sem ele, dá rc=2. `TLC_WORKERS` (padrão 2) ajusta o paralelismo.
  Comando local: `bash scripts/quality/nightly.d/60-tlc.sh`.

## Mutação e fuzz de API

- `nightly.d/30-mutmut.sh`: score por módulo de `cnes_domain` e dos módulos de transformação de
  `data_processor/pipeline` e `data_processor/sources/cnes` e `data_processor/sources/cnes`, score = (killed + timeout) / (total - skipped).
  Mutante recusado pela checagem de tipos conta como morto. Roda num stage com
  cada pacote em `src/<pkg>`, porque o install editável faria os testes importarem o código
  original. Antes do score, um mutante semeado à mão no canário de cada shard precisa morrer.
  `MUTMUT_SHARD` escolhe o shard, e as chaves dos outros shards passam intactas.
- No CI, ele roda no job `mutation` (matriz de shards). O `heavy` exporta
  `QUALITY_SKIP_MUTATION=1`.
- O ratchet de score usa tolerância de 1,0 ponto percentual
  (`ratchet_run scores ... --tolerance 1.0`). Uma queda maior que 1 ponto é regressão; uma
  subida maior que isso só avisa (`ratchet_score_up`). Editar um módulo muda a contagem de
  mutantes e mexe alguns centésimos no score, e isso não deve reprovar o PR.
- O `update` de score só sobe um valor, grava chave nova e remove chave que sumiu. Uma queda,
  mesmo dentro da tolerância, só entra na baseline com `RATCHET_ACCEPT_REGRESSION=1`. Assim a
  tolerância absorve ruído no `check`, mas não abaixa o piso a cada update.
- Limite aceito: a medição é por módulo, então apagar um único teste pode ficar dentro de 1
  ponto (até cerca de N/100 sobreviventes novos num módulo de N mutantes, por PR).
- `checks.d/50-schemathesis-smoke.sh` e `nightly.d/45-schemathesis.sh`: toda operação do
  OpenAPI do `central_api` (app aws em processo, sob moto) responde sem 5xx e conforme o
  schema. O smoke usa 10 exemplos fixos; o nightly usa `API_FUZZ_MAX_EXAMPLES`
  (padrão 300) e registra `api_fuzz_seed`, que se reproduz com `API_FUZZ_SEED`. Também reprova
  status não documentado, request fora do schema aceita e request válida recusada. Exceções, por
  operação, status e check (`LEGITIMATE`):
  - `POST /oauth/token` 400, `positive_data_acceptance`: RFC 8628 recusa `device_code` ou grant
    desconhecido, o que o schema não expressa.
  - `POST /api/v1/activate/confirm` 400, `positive_data_acceptance`: `user_code` válido no schema
    pode não existir.
  - `GET /api/v1/billing/status` 200, `negative_data_rejection`: com billing desabilitado a rota
    responde antes de validar a query.

## Contrato e diferencial do gate de ambiente

- `packages/cnes_infra/tests/contracts/environment_gate_contract.py`: um catálogo de cenários do
  permit e do fence contra três adapters. São eles as transições puras de
  `cnes_domain/environment_gate/gate.py`, o adapter DynamoDB e as requests do product
  frame `aws/mode_canary_dispatch.py`, os dois últimos sob moto.
- Campo do estado observado fora da comparação precisa estar em `EVIDENCE_FIELDS`.
- Cada caso tem um mutante em `environment_gate_mutants.py` que só ele mata. Um caso novo
  precisa de mutante novo.
- `nightly.d/71-gate-differential.sh` roda sequências aleatórias de comandos nos três adapters e
  compara retorno e estado a cada passo (1000 sequências por padrão, `GATE_DIFFERENTIAL_SEQUENCES`).
  - A divergência é reduzida a uma sequência mínima; acrescente-a à mão ao catálogo.
  - O check registra `gate_differential_seed=<n>`. Para reproduzir:
    `GATE_DIFFERENTIAL_SEED=<n> bash scripts/quality/nightly.d/71-gate-differential.sh`.
  - Na suíte rápida, o mesmo teste roda 2 sequências da semente 0.

## Contrato do livro de cota

- `packages/cnes_infra/tests/contracts/quota_ledger_contract.py`: cenários de reserve, consume,
  release, settle (na transação do chamador), reconcile_expired e guardas do `QuotaLedger`,
  sob moto, pelas entradas reais (ledger, control plane, revogação e catálogo).
- `quota_ledger_wire.json` guarda o sha256 das escritas e leituras DynamoDB de cada caso. Cobre
  só as requisições emitidas pelos casos do contrato: mudar item, atributo, condição ou ordem das
  ações exercidas por eles quebra o teste, e caminho fora dos casos não é visto. O dump completo
  sai com `QUOTA_LEDGER_WIRE_DUMP=<dir>`.
- Cada caso tem em `quota_ledger_mutants.py` um mutante (edição do wire ou de uma função do
  ledger) que só ele mata. A suíte rápida confere o caso e os 2 seguintes do catálogo;
  `nightly.d/72-quota-ledger-mutants.sh` roda a matriz inteira.

# Qualidade: como o repositório decide se uma mudança está certa

Esta página descreve as verificações automáticas: o que cada uma garante, como rodá-las e como
acrescentar outra. Leia antes do primeiro PR ou quando um gate falhar. Um **gate** é uma
verificação que reprova a mudança. Um **ratchet** ("catraca") é um gate que tolera problemas
antigos registrados, mas não aceita novos.

| Página | Conteúdo |
|---|---|
| [governance.md](quality/governance.md) | o que bloqueia merge, Sonar, Trivy, exceções de segurança, runners |
| [static-gates.md](quality/static-gates.md) | regras completas de código morto e de ciclos de import |
| [formal-and-contracts.md](quality/formal-and-contracts.md) | contratos, CrossHair, Lean, TLA+, mutação, fuzz, gate de ambiente e livro de cota |

## Escada de escalonamento

Cada regra vive no nível mais barato e mais determinístico que consegue decidi-la. Comece do 1 e só
desça se o nível anterior não der conta.

1. **Tipo**: torne o estado ilegal irrepresentável (pyright strict, `NewType`, `StrEnum`,
   `assert_never`).
2. **Regra estática**: ruff, import-linter, ast-grep ou um check AST em `scripts/quality/`.
3. **Teste**: contrato/porta, property-based, model-based, diferencial, golden.
4. **Prova**: TLA+ para protocolos, CrossHair para funções puras, Lean só com ponte para o
   código.
5. **Runtime**: invariantes `key=value` e simulação determinística.
6. **Julgamento de agente** (skill, prompt, review): só para o que nada acima decide.

Um comentário de review que aparece duas vezes vira regra no menor nível possível.

Regra do tooling: ferramenta madura + ratchet; nada de reimplementar ruff ou Sonar. Foram
removidos os checks AST de parâmetros e aninhamento, o ratchet `complexity`, o gate de distância da
sequência principal, o relatório de fitness (Go, hotspots) e o ratchet noturno do gremlins;
recuperáveis do commit `680ece4d`. Complexidade cognitiva e duplicação ficam com o SonarQube Cloud.

## Camadas e gates

| Camada | Ferramenta | Gate | Status |
|---|---|---|---|
| Tooling | testes dos próprios checks (`tests/quality/`) | `checks.d/00`, required `lint-test-coverage` | ativo |
| Estática | `ruff check`, `pyright` (strict em `src`) | required `lint-test-coverage` | ativo |
| Estática | `ruff format` | `ruff format --check` em `ci_python_gate.sh`, required `lint-test-coverage` | ativo |
| Estática | fronteiras Python: import-linter (`.importlinter`) | `checks.d`, required `lint-test-coverage` | ativo |
| Estática | fronteiras Go: depguard + gofmt, inclusive `_windows.go`; também lint, vet, drift e `go test` | `ci_go_gate.sh`, required `lint-test-coverage`, quando mudam o agente, os goldens Go/Python, os docs que os testes Go leem, o `openapi.json`, o `ci.yml` ou o script; "Gate Go" do Jenkins no release | ativo |
| Estática | fronteiras web: eslint `import-x/no-restricted-paths` | job `ci` do `web-dashboard CI` | ativo, informativo (não é required) |
| Estática | limites do CLAUDE.md (parâmetros, aninhamento), C901 e T20 | `ruff check`, required `lint-test-coverage` | ativo |
| Estática | tamanho de arquivo e de função, regras ast-grep do repo | ratchets `limits` e `ast-grep` (`checks.d/30`, `32`), required `lint-test-coverage` | ativo |
| Estática | código morto: vulture (Python), knip (web), deadcode (Go) | ratchet `dead-code-py` (`checks.d/40`, required `lint-test-coverage`); `dead-code-web` e `dead-code-go` (`nightly.d/40` e `41`) | ativo |
| Arquitetura | fitness function: ciclos entre componentes | ratchet `fitness-cycles` (`checks.d/33`, só Python) | ativo |
| Forma | `NewType` de domínio + codemod LibCST | pyright + drift de contratos | ativo |
| Testes | pytest + cobertura: 100% de branch em `cnes_domain` e `cnes_infra`, 90% nos apps | `ci_python_gate.sh`, required `lint-test-coverage` | ativo |
| Testes | contratos JSON Schema/OpenAPI | drift em `ci_python_gate.sh` | ativo |
| Testes | stateful, diferencial, golden Go→Python, `inline-snapshot`; contrato e diferencial do gate de ambiente; contrato do livro de cota; fixtures do data plane | `checks.d/45-behavior.sh` (perfil `ci`), `nightly.d/20` (perfil `nightly`), `nightly.d/71` (gate), `nightly.d/72` (cota); snapshots na fase `apps` | ativo |
| Testes | mutmut, schemathesis | ratchet de score `mutmut` (job `mutation` do `Quality nightly`); schemathesis em `checks.d/50` (amostra) e `nightly.d/45` | ativo |
| Testes | ordem aleatória (`pytest-randomly`) | `nightly.d/50` | ativo |
| Testes | corrida, caos e entrada inválida (`tests/{property,chaos,negative}/`) | fase `root` de `ci_python_gate.sh`, required `lint-test-coverage`; jobs próprios informativos em `python-quality.yml` ([governance.md](quality/governance.md#workflows-python-além-do-ciyml)) | ativo |
| Formal | TLA+/TLC: claims e leases, bind de dispatch, outbox (`formal/control_plane/`) | `nightly.d/60`; conformidade das transições na suíte rápida | ativo |
| Formal | CrossHair | `nightly.d/70` | ativo |
| Formal | modelo Lean 4 da reconstrução CDC, com provas e vetores | `nightly.d/65`; vetores na suíte rápida | ativo |
| Runtime | pós-condição de PII em todo documento de serving (`pii_field_in_serving`) | na própria escrita do serving | ativo |
| Runtime | simulação por seed de claims e outbox com falhas combinadas (`contracts/claim_simulation.py`) | suíte rápida + `nightly.d/73` | ativo |
| Agente | skills `.claude/`, hook de formatação (`.claude/settings.json`), prompt de review (só PRs para `main`; workflow desabilitado no GitHub) | sem gate; o hook nunca bloqueia | ativo (review inativo) |

"Required" quer dizer exigido pelo GitHub para o merge. Os testes de `cnes_contracts` não rodam em
`ci_python_gate.sh`; rode-os à mão ao mexer no pacote (`uv run pytest packages/cnes_contracts -q`).
Localmente, o pre-commit (`.pre-commit-config.yaml`) roda ruff, formatação e pyright.

## Comandos

```bash
uv run ruff check . && uv run ruff format --check . && uv run pyright
bash scripts/quality/run_checks.sh scripts/quality/checks.d    # rápidos, os mesmos do required
bash scripts/quality/run_checks.sh scripts/quality/nightly.d   # pesados
bash scripts/ci_python_gate.sh                                 # o principal do required
```

Em PR, o label `run-quality-heavy` roda o `Quality nightly`; falha só aplica `needs-quality-review`.

## Ratchet

`scripts/quality/ratchet.py` compara o estado atual com `quality/baselines/<tool>.json`.

- **Violações:** uma chave `path::regra::símbolo` por ocorrência. Número de linha na chave é
  rejeitado, para que editar um arquivo não pareça regressão.
- **Limites:** em `limits` a chave conta linhas de excesso: uma função de 53 linhas gera 3
  ocorrências de `path::function-body::qualname`. Crescer uma violação legada regride; encolher
  pede update.
- **Regras do ruff:** C901, PLR0913, PLR1702 e T20 não têm ratchet. O legado leva `# noqa`
  (ou `per-file-ignores`, nos scripts que imprimem) e o RUF100 recusa noqa sobrando.
  Troca aceita: `noqa` novo passa no gate e se decide na revisão do PR; o PLR1702 não conta
  `match` e o PLR0913 não conta parâmetro com prefixo `_`.
- **Scores:** linhas `<chave> <0..100>` (ex.: score de mutação por módulo), com `--tolerance`.
- **Regressão** (contagem sobe ou score cai além da tolerância) falha.
- **Stale** (a baseline de violações poderia encolher, ou há chave de score nova ou removida)
  também falha. A mensagem traz o comando exato de update.
- **Score que sobe além da tolerância** só avisa (`ratchet_score_up`); o update grava o valor novo.
- Modos, sempre pelo script do check:
  - `RATCHET_MODE=init bash scripts/quality/checks.d/<check>.sh` cria a baseline (ou `nightly.d/`,
    se o check mora lá); falha se ela já existir.
  - `RATCHET_MODE=update bash ...` grava o estado atual; recusa crescimento.
  - `RATCHET_ACCEPT_REGRESSION=1`, junto com `RATCHET_MODE=update`, aceita crescimento localmente.
    Use só com justificativa no PR.
    Renomear ou mover código legado com violação também precisa dele, porque a chave carrega o
    caminho e o símbolo: a chave antiga fica stale e a nova aparece como regressão.

### Crescimento em PR

Em pull request, o `check` também compara o estado atual com a baseline da base do PR, que é o
primeiro pai do merge ref testado, e não a ponta atual da branch. Editar o JSON da baseline à
mão não basta para crescer. Cada chave nova ou maior precisa de uma linha
`<tool> <chave> <contagem> <motivo>` **adicionada pelo próprio PR** em
`quality/accepted-regressions.txt`; linhas herdadas da base não valem. A contagem é o máximo
aceito para a chave. Em ratchet de score (`--kind scores`), o terceiro campo é um piso decimal
de 0 a 100: queda contra a base além da `--tolerance` só passa com linha e score atual no piso
ou acima; sem linha, falha, ainda que caia a 0. Queda dentro da tolerância passa sem linha.
Em push e localmente, só vale a baseline do próprio checkout.

### Escopo e supressões

- Os gates 30, 32, 33 e 40 varrem a lista de `git ls-files --cached --others --exclude-standard`,
  não o filesystem.
- `ast-grep-ignore` inline vira uma chave `path::ast-grep-ignore::símbolo` por match que ele
  esconde, então suprimir também passa pelo ratchet.
- `ast-grep-ignore` de arquivo inteiro (comentário na 1ª linha seguido de linha em branco) é
  proibido: o `32-ast-grep` falha com `ast_grep_whole_file_ignore path=...`.

### Execução

- Cada check roda sob `timeout`: `QUALITY_CHECK_TIMEOUT`, padrão 600 s. O job `heavy` do
  `quality-nightly.yml` usa 2400 s. Estouro dá rc=124, ou 137 se o processo precisar ser morto.
- Checks aleatórios registram a semente no log. Reproduza com a mesma variável:
  `RANDOM_ORDER_SEED` (`nightly.d/50`), `API_FUZZ_SEED` (`45`), `GATE_DIFFERENTIAL_SEED` (`71`) ou
  `CLAIM_SIMULATION_SEED` (`73`). Exemplo:
  `RANDOM_ORDER_SEED=<n> bash scripts/quality/nightly.d/50-random-order.sh`. O `nightly.d/20` é
  exceção: na falha, o Hypothesis imprime o `@reproduce_failure` a usar.

Para levar o ratchet a outro repositório: `quality-kit/README.md`.

## Como adicionar um check

1. Adapter em `scripts/quality/adapters/<tool>.py` que converte a saída da ferramenta em
   chaves ou scores; testes em `tests/quality/` (rodam no próprio `checks.d`).
2. Script `scripts/quality/checks.d/NN-<tool>.sh` se for rápido (até ~60 s), ou
   `nightly.d/` se for pesado. A primeira linha de comentário, em inglês, diz o que o gate
   garante.
3. Usar `ratchet_run` de `scripts/quality/lib.sh`.
4. Criar a baseline com `RATCHET_MODE=init` e versionar junto.
5. Provar três casos: regressão semeada falha, baseline atual passa, baseline encolhível
   falha.

Não editar `scripts/ci_python_gate.sh`, `.github/workflows/ci.yml`, `pyproject.toml` ou
`uv.lock` para adicionar um check: o runner já executa tudo em `checks.d`.

Fronteira de import bloqueia direto, sem ratchet: não tem adapter, baseline nem
`RATCHET_ACCEPT_REGRESSION`. O primeiro `lint-imports` deu zero violação, então não há legado a
encolher; `checks.d/20-import-linter.sh` só roda `lint-imports`, e qualquer contrato do
`.importlinter` quebrado falha o gate. O teste `tests/quality/test_import_linter_gate.py` trava
as chaves de cada seção, para que `ignore_imports`, `allowed_imports` e afins não abram exceção
calada.

## Código morto

Código que ninguém usa em produção reprova o gate: vulture no Python (`checks.d/40`, required),
knip no web e deadcode no Go (`nightly.d/40` e `41`). Em Python e Go, código chamado só por teste
conta como morto; no web, os testes contam como uso. Se o gate acusar código novo seu, apague-o.
A whitelist (`quality/vulture_whitelist.py`) só cresce com justificativa no PR. Nenhum gate apaga
código: remover legado é proposta para o dono. Regras completas em
[static-gates.md](quality/static-gates.md#código-morto).

## Fitness de arquitetura

Import novo que fecha um ciclo entre componentes Python reprova o gate (`checks.d/33`); os ciclos
antigos só podem encolher. O que é componente, como tratar namespace e o formato da chave estão em
[static-gates.md](quality/static-gates.md#fitness-de-arquitetura).

## Testes de comportamento

- Perfis Hypothesis no `conftest.py` raiz, escolhidos por `HYPOTHESIS_PROFILE`: `dev` (padrão
  local), `ci` (derandomize; é o padrão quando o Hypothesis detecta CI), `nightly` (1000
  exemplos, semente nova a cada noite) e `crosshair` (backend do CrossHair). O `race` de
  `tests/property/conftest.py` herda do perfil escolhido, com número próprio de exemplos.
- `tests/model/`: `RuleBasedStateMachine` de runs, jobs e units contra uma tabela de
  transições própria do teste, nunca a de `transitions.py`. As runs passam pelo
  `_HarnessState` de `packages/cnes_infra/tests/contracts/clock.py`, o control plane in-memory
  do harness de contratos; renomeá-lo exige ajustar a máquina.
- `tests/differential/`: `reconstruct_from_deltas` contra uma referência em dict, e o golden
  Go→Python de `tests/fixtures/delta_roundtrip/`.
- Golden desatualizado falha e diz como atualizar:
  - delta: `go test ./internal/worker -update-delta-golden`;
  - serving: `uv run pytest <arquivo> --inline-snapshot=fix`;
  - data plane: `UPDATE_GOLDEN=1 uv run python scripts/verify_data_plane_fixtures.py
    docs/fixtures/data-plane`.

## Onde investir em testes

- Teste novo entra no nível de porta/contrato: harness
  `packages/cnes_infra/tests/contracts/`. Conta para a cobertura o código de `cnes_domain` e
  `cnes_infra` que ele exercita, não o control plane in-memory do próprio harness.
- Property-based ou model-based antes de exemplos soltos.
- Unit test novo só para função pura.
- Unit tests existentes não são apagados: o gate de 100% de branch dos packages depende deles.

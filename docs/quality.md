# Qualidade: escada de verificação e ratchet

Fonte única de como o repo decide se uma mudança está certa. Cada regra vive no nível mais
barato e mais determinístico que consegue decidi-la.

## Escada de escalonamento

1. **Tipo**: torne o estado ilegal irrepresentável (pyright strict, `NewType`, `StrEnum`,
   `assert_never`).
2. **Regra estática**: ruff, import-linter, ast-grep ou um check AST em `scripts/quality/`.
3. **Teste**: contrato/porta, property-based, model-based, diferencial, golden.
4. **Prova**: TLA+ para protocolos, CrossHair para funções puras, Lean só com ponte para o
   código.
5. **Runtime**: invariantes `key=value` e simulação determinística.
6. **Julgamento de agente** (skill, prompt, review): só para o que nada acima decide.

Um comentário de review que aparece duas vezes vira regra no menor nível possível.

## Camadas e gates

| Camada | Ferramenta | Gate | Status |
|---|---|---|---|
| Estática | `ruff check`, `pyright` (strict em `src`) | required `lint-test-coverage` | ativo |
| Estática | `ruff format` | ratchet `ruff-format` em `checks.d` | ativo |
| Estática | fronteiras Python: import-linter (`.importlinter`) | `checks.d`, required `lint-test-coverage` | ativo |
| Estática | fronteiras Go: depguard + gofmt, inclusive `_windows.go` | "Gate Go" do Jenkins, só no release | ativo; hoje a fronteira Go só é checada no release, não em PR |
| Estática | fronteiras web: eslint `import-x/no-restricted-paths` | job `ci` do `web-dashboard CI` | ativo, informativo (não é required) |
| Estática | limites do CLAUDE.md, C901 + T20, regras ast-grep do repo | ratchets `limits`, `complexity` e `ast-grep` (`checks.d/30`, `31`, `32`), required `lint-test-coverage` | ativo |
| Estática | código morto: vulture (Python), knip (web), deadcode (Go) | ratchet `dead-code-py` (`checks.d/40`, required `lint-test-coverage`); `dead-code-web` e `dead-code-go` (`nightly.d/40` e `41`) | ativo |
| Arquitetura | fitness functions: ciclos entre componentes, distância da sequência principal (D), profundidade, mixins, hotspots | ratchets `fitness-cycles` e `fitness-main-sequence` (`checks.d/33` e `34`, só Python); relatório completo com Go e hotspots em `nightly.d/60` | ativo |
| Forma | `NewType` de domínio + codemod LibCST | pyright + drift de contratos | planejado (WS4) |
| Testes | pytest + cobertura (100% branch packages, 90% apps) | required | ativo |
| Testes | contratos JSON Schema/OpenAPI | drift em `ci_python_gate.sh` | ativo |
| Testes | stateful, diferencial, golden Go→Python, `inline-snapshot`; contrato e diferencial do gate de ambiente; contrato do livro de cota | `checks.d/45-behavior.sh` (perfil `ci`), `nightly.d/20` (perfil `nightly`), `nightly.d/71` (gate), `nightly.d/72` (cota); snapshots na fase `apps` | ativo |
| Testes | mutmut, gremlins, schemathesis | ratchets de score `mutmut` e `gremlins` (job `mutation` do `Quality nightly`); schemathesis em `checks.d/50` (amostra) e `nightly.d/45` | ativo |
| Testes | ordem aleatória (`pytest-randomly`) | `nightly.d` | ativo |
| Formal | TLA+/TLC, CrossHair, Lean | `nightly.d` | planejado (WS6, WS7, WS9) |
| Runtime | simulação determinística, invariantes | suíte rápida + `nightly.d` | planejado (WS8, WS10) |
| Agente | skills `.claude/`, prompt de review | sem gate | planejado (WS12) |

## Comandos

- Checks rápidos, os mesmos do required:
  `bash scripts/quality/run_checks.sh scripts/quality/checks.d`
- Checks pesados: `bash scripts/quality/run_checks.sh scripts/quality/nightly.d`
- Em PR, o label `run-quality-heavy` roda o workflow `Quality nightly`. Falha aplica
  `needs-quality-review` (informativo).

## Ratchet

`scripts/quality/ratchet.py` compara o estado atual com `quality/baselines/<tool>.json`.

- **Violações:** uma chave `path::regra::símbolo` por ocorrência. Número de linha na chave é
  rejeitado, para que editar um arquivo não pareça regressão.
- **Limites e C901:** em `limits` e no C901 de `complexity`, a chave conta unidades de excesso:
  uma função de 53 linhas gera 3 ocorrências de `path::function-body::qualname`, e C901 13 gera
  3 ocorrências. Crescer uma violação legada regride; encolher pede update.
- **Scores:** linhas `<chave> <0..100>` (ex.: score de mutação por módulo), com `--tolerance`.
- **Regressão** (contagem sobe ou score cai) falha.
- **Stale** (baseline poderia encolher ou subir e não foi atualizada) também falha. A mensagem
  traz o comando exato de update.
- Modos, sempre pelo script do check:
  - `RATCHET_MODE=init bash scripts/quality/checks.d/<check>.sh` cria a baseline.
  - `RATCHET_MODE=update bash ...` grava o estado atual; recusa crescimento.
  - `RATCHET_ACCEPT_REGRESSION=1` aceita crescimento localmente. Use só com justificativa no PR.
    Renomear ou mover código legado com violação também precisa dele, porque a chave carrega o
    caminho e o símbolo: a chave antiga fica stale e a nova aparece como regressão.

### Crescimento em PR

Em pull request, o `check` também compara o estado atual com a baseline da base do PR, que é o
primeiro pai do merge ref testado, e não a ponta atual da branch. Editar o JSON da baseline à
mão não basta para crescer. Cada chave nova ou maior precisa de uma linha
`<tool> <chave> <contagem> <motivo>` **adicionada pelo próprio PR** em
`quality/accepted-regressions.txt`; linhas herdadas da base não valem. A contagem é o máximo
aceito para a chave. Em ratchet de score (`--kind scores`), o terceiro campo é um piso decimal
entre 0 e 100: a queda contra a base só passa se o score atual for maior ou igual ao piso, e
uma chave sem linha nunca passa, nem caindo a 0. Em push e localmente, só vale a baseline do
próprio checkout.

### Escopo e supressões

- Os gates 30, 31 e 32 varrem a lista de `git ls-files --cached --others --exclude-standard`,
  não o filesystem; o 31 roda o ruff com `--isolated`, então nem `noqa` nem configuração do
  ruff escondem C901 ou T20.
- `ast-grep-ignore` inline vira uma chave `path::ast-grep-ignore::símbolo` por match que ele
  esconde, então suprimir também passa pelo ratchet.
- `ast-grep-ignore` de arquivo inteiro (comentário na 1ª linha seguido de linha em branco) é
  proibido: o `32-ast-grep` falha com `ast_grep_whole_file_ignore path=...`.

### Execução

- Cada check roda sob `timeout` (`QUALITY_CHECK_TIMEOUT`, padrão 600 s; 2400 s no nightly);
  estouro dá rc=124.
- O nightly de ordem aleatória registra `random_order_seed=<n>`; reproduza com
  `RANDOM_ORDER_SEED=<n> bash scripts/quality/nightly.d/50-random-order.sh`.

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

- `checks.d/40-dead-code.sh` roda o vulture e só gera chave em `packages/*/src` e
  `apps/*/src`. `deploy/` e `scripts/`, sem os testes, entram só como uso. Código chamado só por
  teste conta como morto.
- O uso é global por nome, como no vulture. Um nome usado em qualquer arquivo varrido esconde
  toda definição homônima. Uma string de tipo (`cast("X", ...)`, anotação) conta como uso de `X`
  só se o módulo dela importa ou define `X`; depois disso vale para o repo inteiro.
- `quality/vulture_whitelist.py` declara o que o vulture não vê. Bases e decoradores são
  comparados pelo nome qualificado, resolvido pelo import ou pela definição do próprio módulo:
  - rota de router atribuído de `fastapi.APIRouter()` ou `FastAPI()`;
  - membro de `typing.Protocol`;
  - atributo direto no corpo de dataclass, `Enum`/`StrEnum`, `pandera.DataFrameModel` ou modelo
    pydantic, lido por valor, por `getattr` ou na serialização. Atributo de classe aninhada
    (ex.: `Config` do pandera) continua contando.
- Ganchos pydantic (`@field_validator`, `@computed_field` e afins) e `__getattr__` casam pelo
  nome. A whitelist só cresce com justificativa no PR.
- O vulture varre com `# noqa` neutralizado: o item que o noqa esconderia vira chave
  `suppressed-<regra>` (ex.: `suppressed-unused-function`).
- `nightly.d/40-dead-code-web.sh` roda o knip, pinado no `bun.lock`, no runtime do bun
  (`bun --bun`), depois do `bun run codegen`. Os testes contam como uso. Uma supressão vira chave
  `suppressed-<tipo>`.
- `nightly.d/41-dead-code-go.sh` roda o deadcode, pinado pela diretiva `tool` de
  `apps/dump_agent_go/tools.go.mod` (fora do `go.mod` do agente), em `GOOS=linux` e `windows`.
  Uma função só é morta se todo GOOS que compila o arquivo dela a reporta. Chamador de teste não
  conta.
- No nightly, faltar bun, `node_modules` ou Go é falha (rc=2), nunca pulo.
- Nenhum gate apaga código. Remover legado é proposta para o dono.

## Mutação e fuzz de API

- `nightly.d/30-mutmut.sh`: score por módulo de `cnes_domain` e dos módulos de transformação de
  `data_processor/pipeline`, score = (killed + timeout) / (total - skipped). Roda num stage com
  cada pacote em `src/<pkg>`, porque o install editável faria os testes importarem o código
  original. Antes do score, um mutante semeado à mão no canário de cada shard precisa morrer.
  `MUTMUT_SHARD` escolhe o shard, e as chaves dos outros shards passam intactas.
- `nightly.d/31-gremlins.sh`: score por pacote Go (`extractor`, `writer`, `apiclient`, sem
  `generated.go`), com gremlins e Go pinados. O gremlins v0.9.2 só compila com Go 1.27
  (`GREMLINS_BUILD_GOTOOLCHAIN`); os testes mutados rodam no `GOTOOLCHAIN` do CI (1.26.12).
- No CI, os dois rodam no job `mutation` (matriz de shards). O `heavy` exporta
  `QUALITY_SKIP_MUTATION=1`.
- Os dois ratchets de score usam tolerância de 1,0 ponto percentual
  (`ratchet_run scores ... --tolerance 1.0`). Uma queda maior que 1 ponto é regressão; uma
  subida maior que 1 ponto é stale e pede `RATCHET_MODE=update`. Editar um módulo muda a
  contagem de mutantes e mexe alguns centésimos no score, e isso não deve reprovar o PR.
- O `update` de score só sobe um valor, grava chave nova e remove chave que sumiu. Uma queda,
  mesmo dentro da tolerância, só entra na baseline com `RATCHET_ACCEPT_REGRESSION=1`. Assim a
  tolerância absorve ruído no `check`, mas não abaixa o piso a cada update.
- Limite aceito: a medição é por módulo, então apagar um único teste pode ficar dentro de 1
  ponto (até cerca de N/100 sobreviventes novos num módulo de N mutantes, por PR).
- `checks.d/50-schemathesis-smoke.sh` e `nightly.d/45-schemathesis.sh`: toda operação do
  OpenAPI do `central_api` (app aws em processo, sob moto) responde sem 5xx e conforme o
  schema. O smoke usa 10 exemplos fixos; o nightly usa `API_FUZZ_MAX_EXAMPLES` e registra
  `api_fuzz_seed`.

## Fitness de arquitetura

Métricas de Martin por componente, em `scripts/quality/fitness/`. `I = Ce/(Ca+Ce)`,
`A = abstratos/(abstratos+concretos)`, `D = |A + I - 1|`. Sem acoplamento, I é indefinido;
sem unidade abstrata nem concreta, A é indefinido; com qualquer um indefinido, não há D.

- **Componente.** Python: cada pacote (diretório com `__init__.py`) de `packages/*/src` e
  `apps/*/src`, e cada namespace declarado; um módulo pertence ao pacote que o contém, e o
  pacote pai é um componente distinto dos filhos. Go: cada pacote de `apps/dump_agent_go`, com
  os arquivos de `GOOS=linux` e `windows` unidos (`_windows.go` e `_unix.go` caem no mesmo
  pacote).
  - O grimp só enxerga namespace package (diretório sem `__init__.py`) passado como raiz; sem
    isso, um ciclo por ele passaria calado. Namespace intencional vai em
    `quality/fitness-namespaces.txt`, com o motivo, e o fitness o soma como raiz e componente.
    Hoje a lista tem só `cnes_contracts.manifests`, que o
    `tests/production/infra/test_processing_origins.py` exige como namespace.
  - Para achar um namespace aninhado, o grimp importa o pacote pai: um erro de import nele
    derruba o gate com rc=1.
  - `checks.d/33`, `34` e o `nightly.d/60` falham com rc=2 nestes casos:
    - diretório de `src` com `.py` e sem `__init__.py` fora da lista
      (`fitness_namespace_package`);
    - entrada sem motivo (`fitness_namespace_entry`);
    - entrada cujo diretório ganhou `__init__.py` ou sumiu (`fitness_namespace_stale`).
  - Só entram arquivos de `packages/<pacote>/src` e `apps/<app>/src`, pelo pathspec
    `:(glob)`; um `src` mais fundo, como `packages/x/tests/src`, fica fora.
- **Acoplamento.** Só entre componentes do próprio repo; stdlib e terceiros ficam fora, senão
  todo pacote seria instável.
  - Python, como Martin conta classes: Ca = módulos de fora que importam o componente; Ce =
    módulos dele que importam fora. O grafo é o do grimp (o do import-linter); import tardio
    dentro de função conta.
  - O `__init__` que importa o próprio subpacote é fachada, não acoplamento.
  - Import só de `TYPE_CHECKING` não existe em runtime: fica fora de Ca, Ce e do gate de
    ciclos e aparece à parte no relatório. A coluna conta módulos distintos, como Ce, e os
    ciclos só de tipo contam pares.
  - Go conta pacotes, porque import em Go só existe entre pacotes. O compilador proíbe ciclo,
    então não há métrica de ciclo em Go.
- **Unidades Python.** Contam só classes e funções públicas de topo em módulo público; helper
  `_x` é implementação, e contá-lo puniria a decomposição que o limite de 50 linhas força.
  - Abstrato: `Protocol`, base `ABC`, `metaclass=ABCMeta`, método `@abstractmethod` ou classe
    em que todo método é só `...` ou `raise NotImplementedError`.
  - Dados, fora de A: pydantic, dataclass, `Enum`/`StrEnum`, `TypedDict`, `NamedTuple`, pandera
    e exceções, desde que sem método público. Dado não tem comportamento a variar, e o
    `cnes_contracts` é estável por versionamento de schema, não por abstração. Com método
    público, a classe é concreta.
  - `NewType`, `TypeAlias` e `type X = ...` não são unidades: não têm implementação a
    substituir, e contá-los como abstratos deixaria qualquer pacote subir A com aliases.
- **Unidades Go.** Interface exportada é abstrata, contada onde é declarada. Tipo exportado
  com método exportado e função exportada de topo são concretos. Tipo sem método exportado é
  dado e alias fica fora. `generated.go` (`// Code generated`) e `_test.go` ficam fora.
  - Pacote `main` (`cmd/*`) fica fora de D: ninguém o importa, então Ca = 0 por construção.
  - Folha `internal/*` (Ce = 0) fica fora de D: a interface fica no consumidor ("accept
    interfaces, return structs") e `internal/` zera o Ca de fora do módulo, então D = 1 - A
    seria quase 1 por idioma, não por defeito.
- **Gate de ciclos** (`checks.d/33`, violations): uma chave
  `<pacote>::component-cycle::<pacote importado>`, com contagem 1, por aresta de componente
  dentro de um ciclo de runtime.
  - Aresta nova que fecha ciclo falha.
  - Um import a mais ao longo de uma aresta que já está num ciclo não muda a chave, então não
    trava PR de feature.
  - Os 4 ciclos legados (11 arestas) só encolhem.
  - A contagem por par de módulos em cada aresta é a medida da dívida e fica no relatório
    noturno.
- **Gate de D** (`checks.d/34`, scores): `<pacote>::main-sequence::<nome> <100*(1-D)>`, com
  tolerância de 5 pontos. Só entram os componentes em que uma mudança (um import de módulo ou
  uma unidade) não move D além da tolerância: Ca+Ce e unidades >= `ceil(100/5) - 1 = 19`. Os
  demais ficam só no relatório. Componente que entra ou sai do gate, ou pacote novo com
  massa, aparece como stale e pede `RATCHET_MODE=update`. Go fica fora do gate: nenhum
  pacote não-main passa de Ca+Ce = 13.
  - Como nos ratchets de mutação, o `update` só sobe um score. Para gravar uma queda, mesmo
    dentro da tolerância, é preciso `RATCHET_ACCEPT_REGRESSION=1`.
  - Contra a base do PR, uma queda além da tolerância só passa com a linha
    `fitness-main-sequence <chave> <piso decimal> <motivo>` adicionada pelo PR em
    `quality/accepted-regressions.txt`, e se o score atual for >= o piso.
- **Profundidade**: statements dentro de funções por ponto de superfície pública, só sobre
  unidades concretas (função: 1 + parâmetros sem `self`, `*args` e `**kwargs`; classe: 1 +
  parâmetros do `__init__` + cada método público). Menor é mais raso. Mixins: bases de uma
  classe que são classes concretas do projeto, casadas pelo nome. Hotspots: commits por
  arquivo em 180 dias vezes a complexidade aproximada. Os três são só relatório. Gate para
  qualquer um deles só depois de D-1 (#758) e D-3 (#760), com a linha de base
  pós-refatoração.
- `nightly.d/60-fitness-report.sh` imprime o relatório (e grava em `FITNESS_REPORT_OUT`, se
  definido).
  - Antes, roda o `go test` do extrator e falha (rc=1) se o teste falhar.
  - Sem Go ou em clone raso, falha com rc=2. Em clone raso, o `git log` lista a árvore
    inteira de cada commit de fronteira como alteração e inflaria o churn. Por isso o job
    `heavy` do `Quality nightly` faz checkout com `fetch-depth: 0`.

## Contratos e CrossHair

- Pós-condições `icontract` nas funções puras escalares de `competencia`, `validators`,
  `control_plane/ids`, `control_plane/transitions` e `control_plane/dispatch_identity`. Valem
  em runtime, então a suíte também as exercita.
- `nightly.d/70-crosshair.sh` roda `crosshair check --report_all` em cada alvo de `TARGETS`
  (`scripts/quality/adapters/crosshair.py`), com `CROSSHAIR_BUDGET` segundos de CPU por
  condição (inteiro de 1 a 600, padrão 20). Chave `path::crosshair::função`, uma ocorrência
  por contraexemplo, inclusive a linha `:0: error:` de função com `lru_cache`; baseline vazia.
- Antes, o CrossHair precisa achar um contrato violado semeado. Dá rc=2: quebra, estouro do
  tempo de parede, alvo listado que deixou de ser analisável e `Unable to meet precondition`
  (nenhum caminho chegou às pós-condições). O teste `tests/quality/test_crosshair_contracts.py`
  confere no `checks.d/00` que todo alvo segue analisável.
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

## Formatação

Em 2026-12-19, 752 arquivos Python estavam fora do `ruff format`. O reformat único ficou
adiado para não conflitar com worktrees ativas. Até lá, o ratchet impede arquivo novo ou já
formatado de regredir, e formatar um arquivo legado exige encolher a baseline no mesmo PR.

## Testes de comportamento

- Perfis Hypothesis no `conftest.py` raiz, escolhidos por `HYPOTHESIS_PROFILE`: `dev` (padrão
  local), `ci` (derandomize; é o padrão quando o Hypothesis detecta CI) e `nightly` (1000
  exemplos, semente nova a cada noite). O `race` de `tests/property/conftest.py` herda do perfil
  escolhido.
- `tests/model/`: `RuleBasedStateMachine` de runs, jobs e unidades contra uma tabela de
  transições própria do teste, nunca a de `transitions.py`. As runs passam pelo
  `_HarnessState` de `packages/cnes_infra/tests/contracts/clock.py`, o control plane in-memory
  do harness de contratos; renomeá-lo exige ajustar a máquina.
- `tests/differential/`: `reconstruct_from_deltas` contra uma referência em dict, e o golden
  Go→Python de `tests/fixtures/delta_roundtrip/`. O cenário `delete` fica em
  `xfail(strict=True)` até o conserto de #751.
- Golden desatualizado falha e diz como atualizar:
  - delta: `go test ./internal/worker -update-delta-golden`;
  - serving: `uv run pytest <arquivo> --inline-snapshot=fix`;
  - data plane: `UPDATE_GOLDEN=1 uv run python scripts/verify_data_plane_fixtures.py
    docs/fixtures/data-plane`.

## Contrato e diferencial do gate de ambiente

- `packages/cnes_infra/tests/contracts/environment_gate_contract.py`: um catálogo de cenários do
  permit e do fence contra três adapters. São eles as transições puras de
  `cnes_domain/control_plane/environment_gate.py`, o adapter DynamoDB e as requests do product
  frame `aws/mode_canary_dispatch.py`, os dois últimos sob moto.
- Campo do estado observado fora da comparação precisa estar em `EVIDENCE_FIELDS`.
- Cada caso tem um mutante em `environment_gate_mutants.py` que só ele mata. Um caso novo
  precisa de mutante novo.
- `nightly.d/71-gate-differential.sh` roda sequências aleatórias de comandos nos três adapters e
  compara retorno e estado a cada passo.
  - A divergência é reduzida a uma sequência mínima e vira um caso do catálogo.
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

## Onde investir em testes

- Teste novo entra no nível de porta/contrato: harness
  `packages/cnes_infra/tests/contracts/` sobre adapters in-memory, que conta para a cobertura.
- Property-based ou model-based antes de exemplos soltos.
- Unit test novo só para função pura.
- Unit tests existentes não são apagados: o gate de 100% de branch dos packages depende deles.

# Regras completas: código morto e ciclos de import

Esta página traz os detalhes de dois gates estáticos: o que cada um conta como violação e que
exceções aceita. Leia quando `40-dead-code`, `33-fitness-cycles` ou os checks noturnos de código
morto falharem e o resumo de [quality.md](../quality.md) não bastar. O funcionamento do ratchet
(chaves, baseline, update) está em [quality.md](../quality.md#ratchet).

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

## Fitness de arquitetura

Gate de ciclos de import entre componentes, em `scripts/quality/fitness/`.

- **Componente:** cada pacote (diretório com `__init__.py`) de `packages/*/src` e
  `apps/*/src`, e cada namespace declarado; um módulo pertence ao pacote que o contém, e o
  pacote pai é um componente distinto dos filhos.
  - O grimp só enxerga namespace package (diretório sem `__init__.py`) passado como raiz; sem
    isso, um ciclo por ele passaria calado. Namespace intencional vai em
    `quality/fitness-namespaces.txt`, com o motivo, e o fitness o soma como raiz e componente.
    Hoje a lista tem só `cnes_contracts.manifests`, que o
    `tests/production/infra/test_processing_origins.py` exige como namespace.
  - Para achar um namespace aninhado, o grimp importa o pacote pai: um erro de import nele
    derruba o gate com rc=1.
  - `checks.d/33` falha com rc=2 nestes casos:
    - diretório de `src` com `.py` e sem `__init__.py` fora da lista
      (`fitness_namespace_package`);
    - entrada sem motivo (`fitness_namespace_entry`);
    - entrada cujo diretório ganhou `__init__.py` ou sumiu (`fitness_namespace_stale`).
  - Só entram arquivos de `packages/<pacote>/src` e `apps/<app>/src`, pelo pathspec
    `:(glob)`; um `src` mais fundo, como `packages/x/tests/src`, fica fora.
- **Acoplamento:** só entre componentes do próprio repo. O grafo é o do grimp (o do
  import-linter); import tardio dentro de função conta, o `__init__` que importa o próprio
  subpacote é fachada e import só de `TYPE_CHECKING` fica fora.
- **Gate** (`checks.d/33`, violations): uma chave
  `<diretório do pacote>::component-cycle::<módulo importado>`, com contagem 1, por aresta de
  componente dentro de um ciclo de runtime.
  - Aresta nova que fecha ciclo falha.
  - Um import a mais ao longo de uma aresta que já está num ciclo não muda a chave, então não
    trava PR de feature.
  - A baseline está vazia desde 2026-12-24: qualquer ciclo novo falha.

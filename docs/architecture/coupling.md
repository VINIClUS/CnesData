# Acoplamento entre componentes

Este documento explica como ler a [tabela de acoplamento](coupling-table.md) e o que ela diz
sobre quatro componentes: por que mudar um deles custa caro e como mudar com segurança. Leia
antes de alterar `cnes_domain.control_plane`, de criar um port ou de tentar separar cobrança
de control plane. O que os imports não mostram está em
[acoplamento em runtime](runtime-coupling.md).

## Como ler Ca, Ce, I, A e D

Um **componente** é um pacote Python (diretório com `__init__.py`, ou um namespace declarado).
O pacote pai e cada subpacote são componentes diferentes.

- **Ca** (acoplamento aferente): quantos módulos de fora importam o componente. Responde
  "quem eu posso quebrar se mudar isto?".
- **Ce** (acoplamento eferente): quantos módulos do componente importam algo de fora. Responde
  "quantos dos meus módulos sentem a mudança dos outros?".
- **I** (instabilidade): Ce/(Ca+Ce). Perto de 0, muita gente depende dele e ele depende de
  pouco. Perto de 1, ele depende de muito e quase ninguém depende dele. Um traço quer dizer
  que não há import entre ele e outro componente.
- **A** (abstração): `Protocol` e ABC sobre o total de unidades públicas (essas, mais classes com
  comportamento e funções). Tipo de dado sem método público não conta.
- **D** (distância da sequência principal): |A + I - 1|. Perto de 1 com I baixo, é estável e
  concreto: caro de mudar. É informativo, sem gate ([ADR 0009](../adr/0009-componentes-e-fachadas.md)).

I não é nota de qualidade. Um ponto de entrada, como um worker, fica perto de 1. Um domínio fica
perto de 0. Os dois estão certos. O sinal ruim é a combinação de muito uso com mudança frequente,
ou um componente de I baixo que importa outro de I alto.

A tabela tem limites:

- Conta módulos, não chamadas: um import e vinte imports do mesmo módulo valem igual.
- Conta import dentro de função e ignora import só de `TYPE_CHECKING`.
- Não conta o `__init__` que reexporta o próprio subpacote.
- Não vê dois processos que leem o mesmo item do DynamoDB.
- É uma foto do commit indicado no topo dela. Nenhum gate a compara com o código atual, para
  que um import novo não derrube PR de feature. O que é bloqueado é ciclo novo: ver
  [fitness de arquitetura](../quality.md#fitness-de-arquitetura).

## `cnes_domain.control_plane`: mudança cara

É o vocabulário do sistema: entidades, estados, comandos, consultas, erros e IDs. Quase tudo o
usa, e ele usa pouco. É uma posição correta, mas concreta: os outros módulos dependem das
classes, não de uma interface. Por isso trocar um campo aparece em muitos lugares.

O que tratar como estável:

- **`entities.py`**: os campos e as validações. As entidades herdam de `ControlPlaneModel`
  (pydantic, imutável, com tipos estritos e `extra="forbid"`, que recusa campo desconhecido).
- **`enums.py`**: os valores são gravados como texto.
- **`ids.py`**: `job_id` e `unit_id` são hash dos campos de identidade.
- **`transitions.py`**: as mudanças de estado permitidas.

### Por que `entities.py` é também um formato de banco

`encode_model`, em `cnes_infra/control_plane/dynamodb_codec.py`, grava a entidade inteira como
JSON no atributo `payload`. `decode_model` lê esse JSON e valida de novo. O item não guarda
versão de schema. Disso saem quatro consequências:

1. Campo novo obrigatório torna ilegível todo item já gravado.
2. Campo novo com default lê o item antigo, mas passa a ser gravado sempre, até quando vale
   `None`. O código anterior recusa esse item, porque o campo é desconhecido para ele. API e
   processor leem os mesmos itens, então basta um deles estar numa versão anterior. Um
   rollback também cai nesse caso.
3. Validação mais rígida pode recusar item antigo que era válido quando foi gravado.
4. A escrita condicional compara o texto do `payload` (`put_action`, `check_action`). Quase
   sempre o texto comparado é o que acabou de ser lido. Entre as exceções conhecidas,
   `DynamoDBControlPlane._cancel_unit_action` gera o JSON da unit de novo em vez de usar o texto
   lido. Se o JSON novo difere do gravado, o DynamoDB recusa a escrita. Com um campo novo em
   `RunUnit`, é o que ocorre com uma unit antiga: o cancelamento do run falha por conflito. O mesmo
   padrão existe em `DynamoRevocationStore.save_revocation_progress`, no progresso de revogação.

Um item ilegível pode afetar mais do que ele mesmo. `read_outbox_page` decodifica a página de
eventos inteira, e um evento inválido derruba a leitura da página.

### Como evoluir com segurança

**Acrescentar campo.** Dê um default que represente "item antigo". Depois separe em duas
entregas: na primeira, todos os leitores aceitam o campo e ninguém o grava; na segunda, a
gravação começa. Só o default não basta para a primeira, pelo motivo 2: a gravação precisa omitir
o campo enquanto ele não for usado. Mudar `encode_model` não cobre tudo: há código que serializa
a entidade por conta própria, como `dynamodb_revocation_units.py` (`RunUnit`) e
`aws/mode_canary_dispatch.py` (`RunDispatch`). Procure todos antes. Não volte a uma versão
anterior à primeira entrega depois que a segunda gravar itens. Em `RunUnit`, corrija antes o
cancelamento descrito no motivo 4. Teste com um `payload` antigo literal, não com um objeto
criado pela classe nova.

**Renomear ou remover campo.** Trate como campo novo mais migração: ler os dois formatos,
gravar o novo, regravar os itens antigos e só então apagar o nome antigo. Remover direto
quebra a leitura, porque o campo que sobrou no item vira desconhecido.

**Acrescentar valor de enum.** Leitor antigo recusa valor que não conhece. Publique os leitores
primeiro. Revise as tabelas de `transitions.py` e os conjuntos de estados fora do domínio, como
`RECOVERABLE_RUN_STATES` em `dynamodb_run_codec.py`, que decide o que a recuperação encontra.

**Mudar campo que entra em ID ou chave.** Não é evolução, é identidade nova. `job_id`,
`unit_id` e as chaves de `dynamodb_keys.py` precisam dar o mesmo resultado numa repetição. Se o
cálculo muda, a repetição não reconhece o que já existe e cria outro. O `dispatch_id`, que é
também o nome da execução na Step Functions, é um caso à parte: com um dispatch ainda ativo,
`_dispatch_replay` (`dynamodb_dispatch.py`) devolve o gravado sem recalcular o ID.

Há no repo um modelo mais tolerante. O gate de ambiente e o fence de promoção gravam cada campo
num atributo próprio e tratam a falta dos opcionais (`decode_fence` em
`dynamodb_promotion_snapshot.py`). Eles aceitam item antigo e ignoram atributo desconhecido.

## `cnes_infra.control_plane`: dependentes demais para um adapter

Um adapter traduz uma interface do domínio para uma tecnologia, aqui o DynamoDB. O esperado
seria só a montagem dos apps importar esse pacote. Rotas e serviços, em geral, usam o port. Mas
outros pacotes de infra importam as peças internas: chaves, codec e transação. O maior
consumidor é `cnes_infra.billing`; `cnes_infra.auth` e `cnes_infra.aws` vêm depois.

O motivo provável (inferido do código): as peças são um kit genérico de DynamoDB que mora dentro
do adapter. Mudar `dynamodb_codec.py` ou `dynamodb_keys.py` é, portanto, mudar cobrança e
autenticação.

### O ciclo com `cnes_infra.billing`

Os dois pacotes se importam. Parte do ciclo é endereço errado de código comum; parte é regra de
negócio.

| Sentido | O que é importado | Cortar é |
|---|---|---|
| billing para control_plane | `dynamodb_codec`, `dynamodb_keys` (a maior parte) | fácil: funções sem regra de cobrança, cabem num pacote neutro |
| billing para control_plane | `TENANT_CAPACITY_SCOPE`, `EDGE_AGENT_SCOPE` em `dynamodb_quota_recovery.py` | fácil: constantes |
| billing para control_plane | `dynamodb_run_codec` (cota e revogação) | difícil: o item do run entra na transação da cobrança |
| billing para control_plane | `DynamoDBControlPlane` em `dynamodb_revocation*.py` | médio: `DynamoRevocationStore` cria o adapter; poderia recebê-lo pronto |
| control_plane para billing | `DynamoRevocationStore` em `dynamodb_billing.py` | médio: é o par da linha acima; poderia vir da montagem |
| control_plane para billing | `settings` em `dynamodb_adapter.py` | fácil: só configuração |
| control_plane para billing | `billing.keys` e as funções de `dynamodb_items` | médio: movíveis, mas usadas nas transações abaixo |
| control_plane para billing | `dynamodb_quota_actions`, `dynamodb_quota_counters`, `QuotaLedger` | difícil: regra de cota dentro da transação |

O difícil é o que precisa ser gravado junto, numa só transação do DynamoDB:

- criar o run e reservar a cota (`dynamodb_quota.py`);
- criar tenant ou agente e ocupar a capacidade do plano (`dynamodb_tenants.py`,
  `edge_registration.py`);
- publicar o dataset e consumir a reserva (transação em `dynamodb_publication.py`;
  `dynamodb_billing_fences.py` só monta as ações).

Separar esses casos em duas gravações abriria uma janela com run sem cota, ou cota sem run.
Mover só as peças fáceis reduz o ciclo, mas não o elimina.

O sentido control_plane para billing usa quase sempre import dentro de função. Isso evita erro
na carga do módulo, não o acoplamento: o ciclo existe e a tabela o conta.

## `cnes_infra.billing`: por que depende de tanto

O pacote junta trabalhos diferentes, e cada um puxa uma dependência:

- **Cota e capacidade** gravam junto com run, tenant e agente. Puxam entidades e codec do
  control plane.
- **Catálogo e projeção** guardam conta, plano e direito de uso na mesma tabela, com a mesma
  outbox e a mesma idempotência. Puxam chaves e codec.
- **Webhook, recuperação e reconciliação** traduzem a Stripe para o domínio. Puxam
  `cnes_domain.billing`.
- **Revogação** cancela runs em andamento. Puxa comandos, estados e o adapter.

A dependência de `cnes_domain.billing` é a saudável: adapter olhando para o domínio. Um I alto
aqui é esperado. O que pesa é a dependência lateral, de um adapter para outro, porque nenhuma
interface a protege. O `.importlinter` ordena as camadas, mas não proíbe
imports entre pacotes de `cnes_infra`.

## `cnes_domain.ports`: a fronteira saudável

Um **port** é a interface que o domínio pede e a infra implementa. É usado pelos dois apps
principais e depende só do domínio. Trocar o adapter não deve mudar quem usa o port.

Regras que o código pratica ao criar um port:

1. **É um `Protocol`**, não classe abstrata. O adapter não herda dele. Use
   `@runtime_checkable` só onde houver `isinstance`; hoje vários ports têm o decorador sem
   esse uso.
2. **Fala a língua do domínio.** Recebe e devolve entidades, comandos e consultas. Nada de
   boto3, polars ou HTTP na assinatura. O `.importlinter` proíbe boto3 e HTTP em todo o
   `cnes_domain`; polars nenhum gate proíbe.
3. **Tenant explícito** no argumento ou dentro do comando, nunca lido de contexto global.
   Ficam sem ele as operações que atravessam tenants (`list_recoverable_runs`, a outbox), as
   feitas por conta ou por referência de execução, as do gate que agem sobre o ambiente (como o
   fence), o `PublicLeadStore` e o object store, que recebe a chave pronta.
4. **Síncrono.**
5. **Pequeno.** `AuditSinkPort` tem um método e `ObjectStorePort`, cinco. `ControlPlanePort` é
   a maior exceção, não o modelo: junta jobs, runs, cobrança, publicação e outbox.
6. **Dados de apoio imutáveis**, como `ObjectStat`, ao lado do port. Comandos e entidades do
   control plane ficam no pacote deles.
7. **Erros de domínio fora de `ports/`**, como `Conflict` em `control_plane/errors.py`.
8. **Um contrato de teste comum** para as implementações, em
   `packages/cnes_infra/tests/contracts/`. Control plane, object store, auditoria e gate de
   ambiente têm; executor e serving não têm um ali.

`repository.py` e `storage.py` são legado: usam `dict[str, Any]` e não recebem tenant. Não os
use como modelo.

### O ciclo dentro do domínio

`cnes_domain`, `cnes_domain.ports` e `cnes_domain.control_plane` também formam um ciclo.
`ports` importa consultas e regras de `control_plane`, o que é natural. A volta vem de
`dispatch_start.py`, que importa tipos de `ports/environment_gate.py` dentro de uma função. A
raiz entra porque `outbox_dispatcher.py` mora nela e usa dois ports. Os dois pontos são de
endereço, sem transação no meio, então são mais fáceis de cortar que o ciclo de cobrança.

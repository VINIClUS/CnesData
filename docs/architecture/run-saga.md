# A run como saga

O que é: como uma run de processamento anda do pedido até a publicação, e o que acontece quando um
passo falha. Leia antes de mexer em dispatch, bind, publicação ou recovery, e quando uma run parar
no meio do caminho. Os estados estão em [run-states.md](run-states.md); a cobrança, em
[billing-flow.md](billing-flow.md).

Tudo aqui vem do código e do IaC (os arquivos de infraestrutura como código). Nada descreve o estado
ao vivo da AWS.

## A ideia em um minuto

Uma **run** transforma os dados de um tenant (município) e de uma competência (mês) em um dataset
publicado. Ela é quebrada em **units** (tarefas pequenas), agrupadas em **waves** (units que podem
rodar juntas). Um **dispatch** é a tentativa de executar uma wave em uma execução do Step Functions.

A run é uma **saga**: uma sequência de transações pequenas, sem uma transação única que cubra tudo.

- **Orquestrada.** `RunPlanningService` (`central_api`) e `PipelineCoordinator` (`data_processor`)
  decidem o próximo passo lendo o estado no DynamoDB.
- **Assíncrona.** Iniciar a execução não espera o resultado. O progresso volta pelo DynamoDB.
- **Com consistência eventual.** Entre dois passos, o DynamoDB, o S3 e o Step Functions podem
  discordar por um tempo.
- **Para a frente, quase sempre.** A falha comum se resolve repetindo o passo ou abrindo outra
  geração do dispatch. Desfazer é exceção: vale para o início da execução, a cota
  mensal esgotada e a revogação.

## Caminho feliz

```mermaid
sequenceDiagram
    participant C as Coordenador
    participant D as DynamoDB
    participant S as Step Functions
    participant W as Task da unit
    participant O as S3
    participant A as Entrega de auditoria
    C->>D: reserva a wave (dispatch RESERVED)
    C->>D: obtém o permit do ambiente (só em produção)
    C->>D: reivindica o início, STARTING (só em produção)
    C->>S: StartExecution com o nome do dispatch
    C->>D: bind (STARTED e referência da execução)
    S->>W: uma task ECS por unit
    W->>D: claim (lease, attempt + 1, fence + 1)
    W->>O: grava as saídas da tentativa
    W->>D: commit da unit e evento na outbox
    Note over C,S: recover-once abre a próxima wave
    W->>D: última unit pronta: run em PUBLISHING
    W->>O: promove objetos e grava o manifest da run
    W->>D: troca o pointer e grava a outbox (transação única)
    A->>D: lê eventos pendentes
    A->>O: grava no bucket de auditoria
    A->>D: marca o evento como entregue
```

O coordenador do diagrama é um papel, não um processo. A `central_api` inicia a primeira wave quando
um manifest aceito completa as entradas de uma run em espera. O `recover-once` do `data_processor`
inicia as seguintes. A task da última unit publica, por `after_persist`. Se não for a última, ela
encontra a própria execução ainda rodando e, em geral, não abre outra wave (ver a exceção em
[limitações conhecidas](#limitações-conhecidas)).

## Dois permits diferentes

O código usa a palavra permit para duas coisas sem relação:

| Permit | Pergunta que responde | Onde vive | Quando vale |
|---|---|---|---|
| `ExecutionPermit` | Quantas units esta run pode rodar em paralelo, e com qual fence de billing? | Calculado por `BillingConcurrencyPolicy`; não é um item gravado | Em todo início de dispatch |
| `UnitPermit` | O ambiente está livre para iniciar uma execução? | Semáforo único do ambiente no DynamoDB | Só com a política de produção ligada |

Apesar do nome, o `UnitPermit` cobre um dispatch inteiro, não uma unit. Depois de obtê-lo, o código
conta a tentativa do mês (`MONTHLY_ATTEMPT_LIMIT`), que só volta com
[recusa provada](#a-tentativa-volta-para-a-cota). Sem a política de produção, a admissão é livre
(`UNGATED_ADMISSION`): não há semáforo nem `STARTING`.

## Passo a passo

| Passo | O que grava | Se falhar |
|---|---|---|
| Reservar a wave | Dispatch `RESERVED`, se a run e as units ainda forem as lidas (`reserve_run_dispatch`) | Conflito sobe como erro. Repetir a mesma wave devolve a mesma reserva enquanto o lease dela valer; depois, abre outra geração |
| Obter o permit | Semáforo e, depois, contador mensal (`EnvironmentAdmission.admit`) | Fence fechado ou semáforo ocupado: adia, e o dispatch segue `RESERVED`. Cota mensal esgotada: cancela a reserva e devolve o permit adquirido agora |
| Reivindicar o início | Dispatch e semáforo em `STARTING`, com o fence conferido, em uma transação (`claim_start`) | Quem perde a disputa adia e passa por `settle`: se a execução não existe e o semáforo ainda está `RESERVED`, a reserva é cancelada e o semáforo, liberado |
| Iniciar o Step Functions | Nada no DynamoDB; a execução tem o nome do `dispatch_id` | O erro sobe. Uma execução que já existe com a mesma entrada conta como sucesso. Recusa definitiva fecha o dispatch como `FAILED` e libera o semáforo (ver [abaixo](#quando-o-envio-é-recusado)); erro ambíguo mantém `STARTING` |
| Bind | Dispatch `STARTED` com a referência da execução; depois, bind e renovação do semáforo e, se a run tiver registro de billing, a execução nele (`callbacks.started`) | Conflito de transação no bind do dispatch: até cinco tentativas. Outro erro: em geral, compensa (ver [abaixo](#quando-a-compensação-falha)) |
| Rodar as units | Claim: lease, `attempt` e `fencing_token`. Fim: unit e outbox; se degradou, também a run | Erro do processamento: volta a `FAILED_RETRYABLE` e pode repetir. Na terceira tentativa, ou com saída inválida, a falha é final; fonte opcional vira `SUCCEEDED_DEGRADED` |
| Promover objetos | Só S3: objetos da tentativa vão ao destino, e o manifest da run é gravado (`DatasetPublisher`) | A run fica em `PUBLISHING`, e o pointer antigo continua valendo. A retomada mantém o `published_at` do manifest já gravado; se as saídas divergirem, falha com `object=immutable`. Se `tmp/` já expirou, ver [retomada sem `tmp/`](#retomada-sem-tmp) |
| Trocar o pointer | Versão, pointer, run, evento na outbox e billing, em uma transação (`publish_dataset`). O pointer só anda se a run for a mais nova (ver [abaixo](#qual-run-fica-no-pointer)) | Nada é gravado. Se a publicação idêntica já existir, ela é aceita, mesmo que o pointer já esteja em outra versão; senão, o conflito sobe |
| Entregar a auditoria | Dois objetos no S3 (identidade e data); depois, a marca de entregue (`dispatch_once`) | Falha ao entregar ou marcar: o evento continua pendente e volta quando o cursor recomeçar. Evento que não decodifica: conta como falha e continua pendente até a correção manual; os outros saem e o cursor avança |

A troca do pointer é o **ponto sem retorno**. Antes dela, ninguém lê o dataset novo. Depois, a run
está publicada e só resta entregar os eventos. A **outbox** é a fila de eventos gravada na própria
tabela do DynamoDB. Como ela entra na mesma transação, toda publicação deixa o seu evento gravado.

### Retomada sem `tmp/`

Os objetos de `tmp/` (saídas da tentativa e seus manifests) expiram em 35 dias. A publicação só usa
o que já foi gravado fora de `tmp/` quando o objeto de origem não existe; qualquer outro erro de
leitura sobe.

- Sem o manifest da saída, `DatasetPublisher` o recupera do `run-manifest.json`, conferindo tenant,
  competência, dataset, run, unit, tentativa e `manifest_id`.
- Sem a saída na tentativa, aceita o destino somente com o sha256 esperado. Destino ausente ou
  diferente é erro.

Se a task cair antes de gravar o `run-manifest.json`, inclusive antes ou no meio da promoção, e `tmp/`
expirar depois disso, a run fica sem recuperação quando faltar o manifest de uma saída. Se só a saída
faltar, vale a regra do destino acima.

### Qual run fica no pointer

O pointer é um por tenant e dataset, sem competência. Vence a maior tupla
(`competencia`, `created_at` da run, `run_id`). Assim, reprocessar um mês antigo não tira o mês mais
recente do dashboard, uma retificação da mesma competência prevalece e o empate dá sempre o mesmo
resultado. A hora da publicação não conta, porque uma run antiga pode ser retomada bem depois.

A run que perde é **superada**. Ela termina em `PUBLISHED` ou `PUBLISHED_DEGRADED`, com versão, evento
e billing na mesma transação, mas o pointer não anda. O resultado é o mesmo de ter publicado antes da
vencedora. O adapter registra `dataset_publication_superseded` no log, e `publish_dataset` devolve o
pointer vigente, que é o da vencedora.

O evento `reconciliation.published` de uma run superada é igual ao de uma vencedora. Quem consome a
outbox ou a auditoria não deve tratar o último evento como a versão vigente; para isso, leia o pointer.

Nos dois casos a transação exige que o pointer continue igual ao lido. Se ele mudou no meio, a
publicação falha com conflito, a run segue em `PUBLISHING` e o próximo `recover-once` decide de novo.

A ordem da vencedora vem da run que o pointer indica. Nenhum código apaga run ou versão, e o TTL não
as alcança. Se mesmo assim faltar uma delas:

| O que falta | O que acontece |
|---|---|
| Só a run | Decide pela competência da versão. Se for a mesma, a run criada depois da versão vence; sem essa prova, falha com `pointer_order_unknown` e o pointer não anda |
| A versão | O dashboard já não lê nada por esse pointer. A publicação o move e registra `dataset_pointer_version_missing` |

### Lease, fencing e retry nas units

- **Lease** é um prazo de posse. A task da unit usa 3.600 segundos, segundo o IaC, e o código não
  renova esse prazo.
- **Fencing token** é um contador que sobe a cada claim. O commit de um dono antigo é recusado
  porque o token dele ficou para trás.
- Um lease vencido pode ser retomado enquanto o dispatch aceitar claims. O limite de três tentativas
  vale para erro do processamento; retomada de lease vencido não tem limite no código.
- O Step Functions repete sozinho apenas `AmazonECS.Unknown`, até três vezes, e a definição não tem
  `Catch`.

## Quando o envio é recusado

Só conta como recusa definitiva `AccessDeniedException`, `StateMachineDoesNotExist` ou
`ExecutionLimitExceeded` no **único envio** daquele início. Se o boto3 reenviou, uma tentativa
anterior com resposta perdida pode ter criado a execução, e o `DescribeExecution` é eventualmente
consistente: não vê-la logo depois não prova nada. Esse caso é tratado como erro ambíguo, assim como
timeout, throttling e falha de conexão.

Na recusa definitiva, `record_refused_start` marca o item do semáforo com `start_state` `REFUSED`,
sem tocar no dispatch. Depois que o probe confirma a ausência, a liquidação fecha o dispatch como
`FAILED` e libera o semáforo. O erro sobe do mesmo jeito.

A ordem importa: a run só abre a geração seguinte com o dispatch fechado, e aí a prova já está no
semáforo. Por isso uma falha do probe, uma queda entre fechar e liberar ou outro processo lançando a
mesma run só atrasam a liberação até o próximo `reconcile`. Se a revogação fechar o dispatch como
`CANCELED` com o envio em voo, a marca continua valendo. `CANCELED` sem a marca não prova nada e
mantém o semáforo.

### A tentativa volta para a cota

A tentativa é contada antes do envio. Quando a liberação sai com `START_REFUSED`, a mesma transação
do DynamoDB que solta o semáforo desconta o dispatch do contador. A devolução acontece uma vez: quem
perde a corrida, ou repete a passada, não encontra mais o permit. Se o processo cair antes dela, a
tentativa segue contada até o próximo `reconcile`. Se o IAM negar a transação, a liberação é
tentada só no semáforo, e a tentativa continua contada.

- **Mês certo.** A marca `REFUSED` guarda em `attempt_period` o mês em que a tentativa foi contada.
  Uma recusa de outubro liquidada em novembro volta para outubro.
- **Consumo atrasado.** O item do mês guarda em `refunded_token` o token do último permit devolvido.
  Um processo que admitiu o mesmo dispatch e só depois tenta contar é adiado, sem gastar cota.
- **Permit novo para dispatch já recusado.** Um processo atrasado pode adquirir o semáforo, já livre,
  para o dispatch que outro processo viu ser recusado. O token é novo, então a tentativa conta outra
  vez e não volta. O início não é enviado, porque o dispatch está fechado, e o semáforo sai, no
  mais tardar, depois que a run abre a geração seguinte. O erro é para mais, nunca acima do teto.
- **O que continua contando:** erro ambíguo, recusa depois de reenvio do boto3, execução compensada,
  reserva cancelada antes do envio e recusa cuja marca não foi gravada.
- **Dispatch contado em dois meses.** Uma reentrada depois da virada conta de novo no mês novo. Só
  volta a tentativa do envio recusado; a outra fica contada (exceção nas versões misturadas).
- **Versões misturadas.** A versão anterior ignora os dois campos. Se ela gravar a marca, o mês não é
  registrado; se ela liberar o semáforo, nada é descontado e a tentativa não volta. Já uma recusa
  marcada pela versão nova e ainda não liberada é devolvida quando a versão nova a liquidar, mesmo
  depois de um rollback. O erro no mês do envio é sempre para mais, nunca acima de 200 inícios.
- **Mês que sobra no semáforo.** Quando a versão anterior libera uma recusa marcada pela nova, o
  `attempt_period` fica no item. Se ela marcar outra recusa depois, a versão nova devolve a
  tentativa daquele mês, caso o dispatch esteja contado nele. No mesmo mês, é a devolução correta.
  Se o dispatch foi contado nos dois meses, ela sai do mês antigo, e o mês do envio fica com a
  tentativa a mais.
- **Rollback para antes da [#840](https://github.com/VINIClUS/CnesData/pull/840).** Essa versão não
  conhece a marca: retém o permit em `REFUSED`, e o semáforo fica ocupado para todos os tenants até a
  versão nova voltar.
- **Verificado.** `tests/integration/gate_versions` roda o código anterior à #837 e o anterior à #848
  contra o atual, sobre a mesma tabela no DynamoDB Local
  ([#856](https://github.com/VINIClUS/CnesData/issues/856)). Nos cenários cobertos, o permit não saiu
  sem prova, e reaplicar uma liberação já capturada não devolveu a tentativa de novo. A versão nova
  não reconta o token já devolvido. A anterior reconta, e essa contagem não é devolvida depois.
- **Não verificado.** Não houve corrida simultânea entre as versões: as escritas foram intercaladas
  uma a uma, em ordem fixa.

Esta regra substitui, por decisão do dono do repositório, a da
[#373](https://github.com/VINIClUS/CnesData/issues/373), em que toda falha de início contava.

A passada seguinte abre a próxima geração e envia de novo. Com a causa sem correção, a cota **não
freia mais** essa repetição. O limite é o ritmo do recovery: um envio por run em `PROCESSING` com
unit pronta, até 100 runs por passada (3 runs em 2 passadas são 6 envios). Não há laço dentro da
passada nem espera crescente. Cada ciclo custa uma chamada recusada, a consulta do probe e algumas
escritas no DynamoDB. O sinal é o log `dispatch_start_refused` e, no recovery agendado, o alarme
`processor-degraded`, porque a passada termina com falha. O alarme de cota esgotada não dispara por
recusa.

Por decisão do dono do repositório ([#857](https://github.com/VINIClUS/CnesData/issues/857)), dois
comportamentos são aceitos como estão:

- **Recusa persistente.** Sem backoff nem teto de recusas seguidas. O limite é o ritmo do recovery, e
  o sinal é o log `dispatch_start_refused`.
- **Recontagem do permit novo.** No máximo uma tentativa a mais por dispatch, sem devolução.

## Quando a compensação falha

Compensar o início significa pedir `StopExecution`, fechar o dispatch como `CANCELED` e liquidar o
semáforo. A `central_api` e o `data_processor` usam a mesma função, `compensate_failed_start`, que
antes confere o que ficou gravado:

- **A wave já terminou:** não cancela se a run está em `PUBLISHING` ou encerrada. Se a run segue em
  `PROCESSING`, com outras waves por abrir, só não cancela quando o bind foi confirmado e o passo
  seguinte falhou: a próxima passada fecha o dispatch com o resultado real e abre a wave seguinte.
  Com cancelamento pedido, a wave terminada não evita a compensação, se o bind foi confirmado ou não
  chegou a ser gravado.
- **O bind deu erro, mas ficou gravado com a mesma execução:** não cancela, nem com cancelamento da
  run pedido. Nesse caso a execução roda até o fim e, em produção, ocupa o semáforo até lá.
- **O bind deu erro, e o dispatch já está ligado a outra execução:** para só a execução nova, sem
  fechar o dispatch.
- **Demais casos:** compensa. Entram aqui a falha depois do bind com a wave em andamento e o bind
  recusado com a run em `PROCESSING`, mesmo que a wave já tenha terminado.

Quem chamou liquida o semáforo e propaga o erro original.

A própria compensação pode parar no meio:

- **Uma conferência falha.** Ela lê o DynamoDB. Sem a leitura não há prova de que cancelar é seguro:
  nada é cancelado, fechado nem liquidado. Sobe o erro da leitura, com o original encadeado.
  Sem semáforo, se o lease do dispatch vencer e nenhuma unit tiver lease vivo, a retomada pode abrir
  a geração 2 sem cancelar a primeira execução.
- **`StopExecution` falha.** A execução segue viva, o dispatch não é fechado e o semáforo fica
  ocupado até o `reconcile` ver o fim dela.
- **Fechar o dispatch falha.** A execução já recebeu o pedido de parada, mas o dispatch parece vivo.
- **Liquidar falha.** O dispatch está fechado, e só o semáforo continua ocupado. O `reconcile`
  seguinte o libera, mesmo que a run já tenha reservado outra geração (ver abaixo).

Quem costuma corrigir é o `reconcile` (`EnvironmentAdmission.reconcile`). Ele olha o dono atual do
semáforo e pergunta ao Step Functions o que aconteceu com aquela execução:

| Resposta | O que o `reconcile` faz |
|---|---|
| Rodando | Completa o bind que faltou ou renova o lease: a recuperação é para a frente |
| Terminada | Se o dispatch gravado na run ainda for o do dono do semáforo, fecha-o com o resultado real; em seguida, libera o semáforo |
| Não existe, dispatch `RESERVED` | Cancela a reserva e libera o semáforo |
| Não existe, semáforo `RESERVED`, dispatch já fechado `CANCELED` sem `start_claim` | Libera com `CANCEL_BEFORE_SEND` (ver [revogação](#quando-a-revogação-fecha-o-dispatch)) |
| Não existe, semáforo `RESERVED`, dispatch já fechado com `canceled_before_send` | Libera com `CANCEL_BEFORE_SEND`, seja qual for o token do claim gravado |
| Não existe ou terminada, semáforo `RESERVED` sem referência, dispatch fechado com claim de token anterior | Libera com `CANCEL_BEFORE_SEND` ou `TERMINAL` (ver [admissão atrasada](#quando-a-admissão-chega-atrasada)) |
| Rodando, no mesmo caso do token anterior | Nada: a leitura está atrasada, e vincular a execução antiga prenderia o semáforo |
| Não existe, mas o semáforo tem a referência dela | Nada; o semáforo continua ocupado |
| Não existe, semáforo marcado `REFUSED` | Fecha o dispatch como `FAILED`, se ainda for o dele e estiver aberto, libera o semáforo com `START_REFUSED` e devolve a tentativa do mês |
| Não existe, dispatch `STARTING` sem a marca de recusa | Nada; o semáforo continua ocupado, porque a execução ainda pode aparecer |

A run pode abrir uma geração nova com o semáforo ainda na anterior (por exemplo, 2 e 1), quando a
liquidação falha e a run segue. O dispatch gravado já não é o do dono do semáforo: a geração dele foi
**superada**. O `reconcile` nunca escreve no dispatch atual por causa dela e só libera com prova sobre
a execução do dono:

| Situação do dono superado | O que o `reconcile` faz |
|---|---|
| Execução terminada, com a mesma referência e entrada | Libera com `TERMINAL` |
| Não existe, semáforo `RESERVED` | Libera com `CANCEL_BEFORE_SEND`: sem `STARTING` não houve envio, e a reserva superada não pode mais ser reivindicada. A prova traz `superseded_by` |
| Não existe, semáforo `REFUSED` | Libera com `START_REFUSED` |
| Não existe, semáforo `STARTING` | Nada: a geração anterior pode ter sido fechada por compensação, com uma execução que o `DescribeExecution` ainda não mostra. O semáforo sai quando o fim dela aparecer |
| Rodando, ou não existe com referência gravada | Nada |

A marca `REFUSED` vale em qualquer geração: ela fica no semáforo, e não no dispatch que a run sobrescreve.

### Quando a revogação fecha o dispatch

A revogação de billing fecha o dispatch aberto como `CANCELED`, sem olhar o semáforo e sem gravar
`canceled_before_send`. Só a reserva com lease vencido fica como está, e o `reconcile` a cancela. O que
separa os casos é o que ficou no dispatch:

- **Sem `start_claim`:** o envio nunca foi reivindicado. O claim é gravado antes de qualquer envio, na
  mesma transação que leva o semáforo a `STARTING`, nunca é apagado, e um dispatch fechado não aceita
  outro. O semáforo sai, e a escrita que o libera ainda exige `RESERVED` e nenhuma referência.
- **Com `canceled_before_send`:** o `reconcile` cancelou a reserva antes do envio. A marca vale para
  qualquer permit desse dispatch, inclusive o que uma admissão atrasada adquirir depois, com outro token.
- **Com `start_claim` e sem a marca:** o envio pode estar em voo. O semáforo fica ocupado
  até aparecer o fim da execução ou a marca `REFUSED`.

Se o claim e a revogação disputam o mesmo dispatch, só uma das escritas passa: ou o claim falha e nada
é enviado, ou a revogação relê e fecha o dispatch com o claim gravado.

### Quando a admissão chega atrasada

Um processo pode ler o dispatch `RESERVED`, parar e só pedir o semáforo depois que outro já enviou,
fechou o dispatch e liberou o semáforo. Ele adquire um token novo, mas o claim falha, porque o dispatch
está fechado, com qualquer resultado. O semáforo sai se o claim gravado for de um **token anterior**: o
token só avança depois de uma liberação, e um semáforo reivindicado só é liberado com a execução
terminada ou recusada. Claim do **mesmo token** não prova nada, e o semáforo fica ocupado.

Limites do `reconcile`:

- Só enxerga o dono atual do semáforo. Outro dispatch em `STARTED` espera a próxima retomada da run,
  que consulta a execução e o fecha se ela já terminou.
- Só existe com a política de produção ligada.
- Não roda sozinho. É chamado pelo `recover-once`, por uma admissão que encontra o semáforo ocupado,
  pela liquidação de um dispatch e quando o worker inicia uma wave e vê a run já encerrada.
- Erro do gate ou do Step Functions sobe sem liberar nada.

**Cancelar a run é outra coisa.** O passo que conclui o cancelamento chama o executor sem referência
de execução, então não para o Step Functions. Quem envia a referência é a revogação de billing. Uma
execução que sobrar roda até o fim, mas os commits são recusados, porque a run saiu de `PROCESSING`.

## Quem chama o recovery

O `recover-once` faz o `reconcile` e retoma até 100 runs em `PROCESSING`, `PUBLISHING` ou
`CANCEL_REQUESTED`. Sem ele, uma run de várias waves não passa da primeira, e uma run cuja última
task morreu fica parada.

Segundo o IaC, o módulo `infra/opentofu/modules/schedulers` cria um agendamento a cada 30 minutos
para o recovery e outro para a auditoria. Cada um só existe se receber o ARN da task definition. Em
`infra/opentofu/env/prod/prod.tfvars.example.json`, os dois ARNs são `null`, ou seja, nenhum
agendamento: `scheduler_recovery_task_definition_arn` e `scheduler_audit_task_definition_arn`. O
[runbook de entradas de prod](../runbooks/opentofu-prod-inputs.md) registra o mesmo; o estado atual
da AWS não foi verificado aqui. A operação está em
[recover-once agendado](../runbooks/aws-runtime-validation.md#recover-once-agendado).

## Limitações conhecidas

- Um início com erro ambíguo cuja execução nunca apareceu prende o semáforo do ambiente, sem saída
  automática, e bloqueia todos os tenants. O mesmo vale se o processo cair, ou
  o DynamoDB falhar, entre a recusa e a gravação da marca no semáforo.
- Fora da política de produção, um dispatch sem `start_claim` e com lease vencido deixa de contar
  como ativo (`get_active_run_dispatch`). Aí `after_persist` pode iniciar outra wave, se nenhuma
  unit da run tiver lease vivo (ver [quem chama quem](runtime-coupling.md#quem-chama-quem)).
- O pointer não volta para uma competência menor. O enfileiramento recusa competência posterior ao
  mês corrente em America/Sao_Paulo (422 `competencia_future`). Um pointer já preso continua sem
  reparo: as runs corretas ficam superadas até a competência alcançar a dele, e o
  [runbook](../runbooks/aws-runtime-validation.md#procedimento-de-recovery) proíbe editar itens do
  DynamoDB. Um job criado antes da regra não é reavaliado, e a criação da run segue validando só o
  formato `AAAA-MM`.
- A imagem do `data_processor` anterior à correção da
  [#843](https://github.com/VINIClUS/CnesData/issues/843) não compara a ordem. Em um rollback, ou
  enquanto tasks antigas ainda rodam durante o promote, ela pode retomar uma run antiga e regredir o
  pointer. A imagem nova não desfaz isso: compara só com a run apontada, e o pointer só avança quando
  publicar uma run maior que ela. Confira antes as
  [runs em `PUBLISHING`](../runbooks/aws-runtime-validation.md#runs-em-publishing-antes-de-trocar-a-imagem).
- Objetos promovidos por uma publicação que não terminou não são removidos pelo publisher.
- Não há caller fora dos testes que crie runs: `RunAuthorizationService.authorize_and_create` está
  composto na `central_api`, mas nenhuma rota o chama.

## Onde ler no código

| Assunto | Arquivo e símbolo |
|---|---|
| Início na API | `apps/central_api/src/central_api/services/run_planning.py`, `_start_and_bind` |
| Início no worker | `apps/data_processor/src/data_processor/orchestration/coordinator_dispatch_start.py`, `_start_and_bind` |
| Compensação do início | `packages/cnes_domain/src/cnes_domain/orchestration/dispatch_compensation.py`, `compensate_failed_start` |
| Ordem do pointer | `packages/cnes_infra/src/cnes_infra/control_plane_store/_publication_order.py`, `is_superseded` |
| Avanço da run | `apps/data_processor/src/data_processor/orchestration/coordinator.py`, `PipelineCoordinator` |
| Semáforo e `reconcile` | `packages/cnes_domain/src/cnes_domain/orchestration/dispatch_admission.py`, `EnvironmentAdmission` |
| Dispatch no DynamoDB | `packages/cnes_infra/src/cnes_infra/control_plane_store/dynamodb_dispatch.py`, `DynamoDBDispatch` |
| Units | `apps/data_processor/src/data_processor/orchestration/unit_worker.py`, `UnitWorker` |
| Publicação | `apps/data_processor/src/data_processor/orchestration/publisher.py`, `DatasetPublisher` |
| Entrega da outbox | `packages/cnes_domain/src/cnes_domain/outbox/dispatcher.py`, `dispatch_once` |

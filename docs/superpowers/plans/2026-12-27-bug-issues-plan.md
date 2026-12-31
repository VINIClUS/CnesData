# Plano de correção das issues de bug (2026-12-27)

> **Histórico, concluído (documento de 2026-12-27).** As sete issues foram corrigidas, uma por PR.
> Os blocos **Causa**, **Correção**, **Testes**, **Arquivos**, **Docs** e **Riscos** registram o que
> se planejou; o bloco **Executado** de cada issue diz o que mudou e prevalece sobre eles.
> Documento atual: [run-saga](../../architecture/run-saga.md) e, para o agente,
> [edge-and-contracts](../../architecture/edge-and-contracts.md).

Base: `develop` em `a867a0ecf`. Uma branch e um PR por issue. Causas confirmadas por leitura do código;
cada PR prova a regressão falhando antes da correção. O código prevalece sobre este plano: divergência
encontrada na implementação é registrada no PR.

## Ordem e resultado

| Issue | Depende de | PR |
|---|---|---|
| #810 | nenhuma | #837 |
| #811 | #810 | #840 |
| #819 | #811 | #841 |
| #812 | nenhuma | #834 |
| #820 | nenhuma | #838 |
| #821 | nenhuma | #835 |
| #822 | #821 | #839 |

Cadeias empilhadas porque tocam os mesmos arquivos. Os PRs empilhados apontam para `develop`, pois o
`ci.yml` só roda em PR contra `develop` ou `main`; o diff inclui os commits da dependência até o merge dela.

Três PRs fora do plano completam o trabalho:

| PR | Origem | O que faz |
|---|---|---|
| #847 | #842, depois do #841 | A revogação de billing antes do envio não prende mais o semáforo em `RESERVED`; admissão atrasada de dispatch encerrado também não |
| #848 | decisão do dono, muda regra da #373; depois do #841 | Início recusado com prova devolve a tentativa da cota mensal |
| #849 | #843, depois do #834 | Retomar uma run antiga não faz o pointer voltar para ela |

Da #820 saíram a #845 (evento não canônico ignorado sem log) e a #846 (alarme para
`outbox_event_unreadable`), fora deste plano. Não há `CHANGELOG.md` na raiz, e nenhum PR alterou os
de `apps/`: os itens que os citam não geraram mudança.

## Decisão da #822

Cifra determinística da identidade, com migração do estado legado: há tags publicadas com o formato em
claro, e a issue pede migrar ou forçar extração completa. A chave fica em `secrets.Store`.

## #810

**Executado (#837).** Como planejado, com uma exceção: o comportamento do data_processor mudou em um ponto. A onda intermediária concluída, com a run ainda em `PROCESSING` e o bind confirmado, também deixa de ser cancelada, nos dois apps. Mudou ainda o nome do logger de `dispatch_start_compensated`. O módulo novo exigiu uma entrada no `.importlinter`.

**Causa.** Em apps/central_api/src/central_api/services/run_planning.py, `_start_and_bind` (246-259) chama `_compensate_start` para qualquer exceção em bind, confirm ou `started`. Faltam `_completed_before_bind` e `_settle_foreign_bind`, que o data_processor tem em coordinator_dispatch_start.py (138-228, 256-269). Com resposta de bind perdida ou onda terminada, a API para a execução e grava CANCELED. Confirmado por leitura; o teste da issue não foi executado.

**Correção.** Opção A, sem mudar o comportamento do data_processor. Uma função `compensate_failed_start(control_plane, executor, falha)`, com `falha` em dataclass (dispatch, bind_command, finish, bound) para respeitar o limite de 4 parâmetros, faz em ordem: (1) onda concluída antes do bind: não compensa; (2) sem `bound` e dispatch já STARTED com o mesmo dispatch_id: só cancela a execução se a ref for outra; (3) caso contrário, StopExecution e finish CANCELED. O chamador faz o `settle` e o `raise` em todos os ramos. `completed_before_bind` também é exportado, porque `_bind_dispatch` e o pós-sucesso do data_processor o usam. Não portar para a API a tolerância a PARENT_NOT_PROCESSING nem o settle pós-sucesso: o aceite não exige. Manter o nome `_start_and_bind` nos dois módulos (test_dynamodb_promotion_snapshot.py o importa).

**Testes**

- Novo apps/central_api/tests/services/test_run_planning_compensation.py (test_run_planning.py já excede o ratchet e não pode crescer): test_resposta_perdida_do_bind_preserva_execucao_vinculada
- No mesmo arquivo: test_callback_falho_com_onda_terminada_nao_cancela
- Novo teste em packages/cnes_domain/tests/orchestration para o módulo compartilhado, cobrindo todos os ramos (packages exigem 100% de branch e os testes dos apps não contam)
- Devem seguir verdes: test_bind_falho_cancela_execucao_e_relancamento_cria_geracao_nova, test_callback_started_falho_cancela_execucao_vinculada e test_coordinator_late_binding*.py

**Arquivos**

- packages/cnes_domain/src/cnes_domain/orchestration/dispatch_compensation.py (novo)
- packages/cnes_domain/src/cnes_domain/orchestration/__init__.py
- apps/central_api/src/central_api/services/run_planning.py
- apps/data_processor/src/data_processor/orchestration/coordinator_dispatch_start.py
- apps/central_api/tests/services/test_run_planning_compensation.py (novo)
- packages/cnes_domain/tests/orchestration/test_dispatch_compensation.py (novo)

**Docs**

- docs/architecture/run-saga.md (parágrafo 'Quando a compensação falha': a central_api passa a conferir; remover a referência a #810)
- docs/quality/formal-and-contracts.md (linhas 81 e 88-91)
- packages/cnes_domain/CLAUDE.md (Module Map)
- CHANGELOG.md, se a convenção do repositório pedir

**Riscos**

- O nome do logger de `dispatch_start_compensated` muda; conferir testes com caplog
- Onda concluída e callback falho deixam o dispatch STARTED num run terminal, igual ao data_processor hoje; o permit depende do probe
- formal/control_plane/DispatchBind.tla continua sem modelar falha de confirm/callback com onda terminada; ampliar o modelo não é exigido pelo aceite

## #811

**Executado (#840).** A prova da recusa não é o dispatch `TERMINAL/FAILED`: isso deixava a run abrir a geração seguinte por cima da prova. `record_refused_start` grava `start_state = REFUSED` no item do semáforo, por `refuse_run_dispatch_start`, novo no `ControlPlanePort`. Com a marca e o probe em `ABSENT`, `close_refused_start` fecha o dispatch como `FAILED` e o permit sai com `START_REFUSED`. Com o permit em `STARTING`, dispatch `FAILED` sem a marca retém. `ProcessorStartRefused` só vale sem reenvio do boto3 (`RetryAttempts == 0`); recusa depois de reenvio é ambígua. O risco sobre a cota mensal foi tratado no #848: a recusa provada devolve a tentativa; as exceções estão na run-saga.

**Causa.** `claim_start` grava STARTING no dispatch e no semáforo (dynamodb_dispatch_start.py, `_semaphore_claim`) antes do envio. StepFunctionsExecutor.start (step_functions.py:297-302) transforma recusa definitiva e erro ambíguo na mesma ProcessorExecutionUnavailable. Os dois `_start_and_bind` só fazem `settle`. No reconcile, ABSENT chama `_cancel_reserved`, que exige start_state RESERVED (dispatch_admission.py:481). O permit nunca sai.

**Correção.** Opção A. (1) `ExecutionStartRefused` em cnes_domain.execution. (2) `ProcessorStartRefused(ProcessorExecutionUnavailable, ExecutionStartRefused)` em step_functions.py, só para AccessDeniedException, StateMachineDoesNotExist e ExecutionLimitExceeded; definir ali, não no probe, que é livre de pydantic. (3) Helper no domínio, chamado no except de envio dos dois `_start_and_bind`: se o erro for recusa e houver claim, `finish_run_dispatch` com outcome FAILED e o claim; depois o `settle` e `raise` atuais. (4) Em `_reconcile`, ramo ABSENT: se permit.start_state é STARTING, sem execution_ref, e o dispatch do mesmo id e geração está TERMINAL/FAILED, sem execution_ref e com claim do mesmo token, liberar com resolution START_REFUSED. `release_permit` e a condição DynamoDB já aceitam isso (há prova, sem bind); não muda o gate. Erro ambíguo continua retendo. O próximo passe reserva a geração seguinte.

**Testes**

- Novo teste central_api com moto, parametrizado nos três códigos: recusa e depois outro tenant adquire o permit; novo launch inicia a geração 2
- Equivalente no data_processor (coordinator.resume)
- Domínio, em arquivo novo: ABSENT + STARTING + TERMINAL/FAILED libera; TERMINAL/CANCELED (revogação) e claim divergente retêm
- Domínio: recusa com probe falhando e liberação no reconcile seguinte
- cnes_infra: os três códigos levantam ProcessorStartRefused; ThrottlingException e timeout não
- Sem alteração e verdes: test_ausencia_sem_identidade_reservada_nao_cancela_nem_libera[starting] e test_erro_ambiguo_mantem_permit_apos_grace_sem_prova_de_cancelamento

**Arquivos**

- packages/cnes_domain/src/cnes_domain/execution/ports.py (ou status.py) e __init__.py
- packages/cnes_infra/src/cnes_infra/executor/step_functions.py
- packages/cnes_domain/src/cnes_domain/orchestration/dispatch_admission.py
- packages/cnes_domain/src/cnes_domain/orchestration/dispatch_compensation.py (criado em #810) e __init__.py
- apps/central_api/src/central_api/services/run_planning.py
- apps/data_processor/src/data_processor/orchestration/coordinator_dispatch_start.py
- testes novos em apps/central_api, apps/data_processor, packages/cnes_domain e packages/cnes_infra

**Docs**

- docs/architecture/run-saga.md (linha da tabela 'Iniciar o Step Functions' e linha 'Não existe, dispatch STARTING' do reconcile)
- CHANGELOG.md, se a convenção do repositório pedir

**Riscos**

- dispatch_admission.py tem 523 linhas e o ratchet de file-length permite excesso de 23: a mudança não pode somar linhas líquidas; extrair os predicados para um módulo novo
- ExecutionLimitExceeded pode ser transitório: cada passe abre geração nova e consome uma tentativa da cota mensal (limite 200)
- Queda do processo, ou falha do finish, entre a recusa e a marca durável ainda deixa STARTING preso (mesma janela do erro ambíguo)
- Permit já preso em produção por este caminho não é liberado pela correção: não há marca no dispatch
- Sem política de produção (claim None) o comportamento não muda

## #819

**Executado (#841).** O item (b) da correção não valeu para `STARTING`: permit superado, ausente e em `STARTING` **retém**, porque a execução de um dispatch compensado existiu e o `DescribeExecution` pode responder atrasado. Superado e ausente só sai em `RESERVED` (`CANCEL_BEFORE_SEND`) ou com a marca `REFUSED` do #840 (`START_REFUSED`). A resolution `SUPERSEDED` e o módulo `dispatch_supersession.py` não foram criados; a regra é `supersedes`, em `dispatch_compensation.py`. Um permit já preso só se libera sozinho se a execução aparece como terminada ou se ele está em `RESERVED`.

**Causa.** `_terminal_dispatch` (dispatch_admission.py:373-374) e `_cancel_reserved` (485-491) exigem que o dispatch gravado na run seja o do dono do permit. `get_run_dispatch` guarda só a geração atual, e `reserve_run_dispatch` abre generation+1 depois de um dispatch TERMINAL, sem olhar o semáforo. `recover` retoma as runs mesmo com o reconcile falhando. O permit da geração anterior fica sem saída. O mesmo ocorre com permit RESERVED nunca reivindicado cujo lease venceu (por leitura; a issue não cita).

**Correção.** Opção A, só no domínio. Superado = dispatch existe, permit.generation não é None, dispatch_id diferente do holder e dispatch.generation > permit.generation. Uma geração nova só é reservada se a anterior está TERMINAL ou nunca foi reivindicada (`_dispatch_replay` devolve a atual quando há claim e não é terminal). Então: (a) probe TERMINAL em permit superado: passa pelas checagens de execution_ref e request_sha256 e libera, sem `finish_run_dispatch`; (b) probe ABSENT, superado e sem execution_ref (RESERVED ou STARTING): libera com resolution SUPERSEDED; (c) RUNNING ou ABSENT com execution_ref: retém, como hoje. A condição de geração maior mantém verdes os testes de mismatch existentes ('identity' usa geração igual, 'generation' usa o mesmo id), sem mudar o contrato que a exploração apontava.

**Testes**

- Novo teste central_api + coordinator com moto (roteiro da issue, imports ajustados para as fachadas atuais), throttled=1 e 2: o semáforo acompanha a geração e o rival não fica preso
- Domínio, em arquivo novo: superado + TERMINAL libera sem escrever no dispatch
- Domínio: superado + ABSENT sem execução libera, para RESERVED e para STARTING (este cobre a recusa de #811 com probe falhando)
- Domínio: superado + RUNNING retém; superado + ABSENT com execution_ref retém; execução ou digest divergentes retêm
- Verde sem alteração: test_dispatch_admission_claims.py

**Arquivos**

- packages/cnes_domain/src/cnes_domain/orchestration/dispatch_admission.py
- packages/cnes_domain/src/cnes_domain/orchestration/dispatch_supersession.py (novo, se preciso para o limite de linhas)
- testes novos em apps/central_api/tests/services e packages/cnes_domain/tests/orchestration

**Docs**

- docs/architecture/run-saga.md (bullet 'Liquidar falha' e o parágrafo da exceção de geração, linhas 119-135)
- CHANGELOG.md, se a convenção do repositório pedir

**Riscos**

- Mesmo ratchet de dispatch_admission.py (523 linhas) e baseline de mutmut 86,06
- A segurança depende do invariante de que geração nova só nasce de anterior terminal ou nunca reivindicada; registrar no teste
- A revogação de billing fecha dispatch sem esperar o envio, mas a run sai de PROCESSING e não reserva geração nova
- Diferente de #811, o permit já preso por este caminho se libera sozinho após o deploy, no primeiro reconcile com probe respondendo

## #812

**Executado (#834).** Correção como planejada, em `_recorded_published_at`. Os testes ficaram em `test_publisher_resume.py`, arquivo novo; `test_publisher.py` e o teste de chaos opcional não mudaram. A ordem entre runs diferentes, que este item não tratava, veio no #849.

**Causa.** DatasetPublisher.publish grava o run-manifest.json em chave fixa por run (publisher.py, _write_run_manifest) antes de publication_policy e publish_dataset. O payload leva published_at=request.now, que no resume é o relógio atual (coordinator.resume, self._dependencies.clock()). Se algo falha depois do put, a retomada gera outros bytes para a mesma chave. S3ObjectStore._put_staged (IfNoneMatch='*') levanta Conflict('object=immutable') e o run fica preso em PUBLISHING. O adapter está correto. Entre os campos do manifest, o que muda entre tentativas é published_at.

**Correção.** Opção A, restrita a publisher.py. Criar um helper privado (por exemplo _recorded_published_at(store, key, now)) e usá-lo em _write_run_manifest. Manter request.now em DatasetVersion.created_at e no evento, porque nada deles foi gravado quando publish_dataset falha. Não mexer em s3.py, contratos nem coordinator. Corrida entre dois recoverers: o perdedor recebe Conflict e converge na passada seguinte.

**Testes**

- apps/data_processor/tests/orchestration/test_publisher.py: test_retomada_com_relogio_posterior_publica_apos_falha_no_pointer. publish_dataset falha uma vez depois do manifest; a segunda publish usa now+1s, avança o pointer e mantém o published_at original. Deve falhar antes da correção com Conflict object=immutable.
- Mesmo arquivo: test_manifest_existente_com_saidas_divergentes_segue_recusado (a imutabilidade é preservada).
- Opcional: estender tests/chaos/test_publisher_pointer_recovery.py com falha depois do manifest e relógio diferente.

**Arquivos**

- apps/data_processor/src/data_processor/orchestration/publisher.py
- apps/data_processor/tests/orchestration/test_publisher.py
- tests/chaos/test_publisher_pointer_recovery.py

**Docs**

- docs/architecture/run-saga.md (linha 85 da tabela e item #812 nas limitações, ~180-182)
- docs/roadmap.md:32 (tirar #812 da lista de abertos)

**Riscos**

- apps/data_processor/tests/orchestration/test_publisher.py já excede 500 linhas na baseline limits.json (file-length 30) e o ratchet impede crescer. Colocar o teste novo em um arquivo novo.
- published_at passa a ser o da primeira tentativa que gravou o manifest, e pode anteceder pointer.updated_at.
- Fakes de ObjectStorePort nos testes precisam ter stat/put com semântica de imutabilidade, senão o teste não falha antes da correção.
- Não verificado em produção; a falha foi injetada.

## #820

**Executado (#838).** Como planejado, com duas diferenças: o índice é comparado antes de decodificar, então um candidato obsoleto do GSI não conta como falha; e `KeyError` também é tratado, além do erro de validação. O evento ilegível deixou de disparar o alarme `processor-degraded`, porque `dispatch_once` agora termina normalmente; a tarefa ainda sai com código 1, e os alarmes do scheduler continuam valendo.

**Causa.** dispatch_once chama read_outbox_page fora do try por evento (outbox/dispatcher.py:35). DynamoDB _pending_outbox_event usa decode_model sem tratamento (dynamodb_publication.py). Um payload inválido derruba a página inteira antes de qualquer entrega e de advance_outbox_cursor. Como o cursor persistido não muda, a mesma página volta em todo ciclo. Não há caminho de produção conhecido que grave um item assim (teste com item corrompido à mão).

**Correção.** Opção A. O item continua gravado e pendente no GSI, sem perda, e volta quando o cursor recomeçar, gerando nova falha visível. Erros de SDK continuam subindo. O try envolve apenas o decode_model. Adicionar o campo com default no fim do dataclass OutboxPage, para não quebrar os fakes. Log no formato outbox_event_unreadable pk=%s sk=%s, sem o payload.

**Testes**

- packages/cnes_infra/tests/control_plane/ (arquivo novo, DynamoDB via moto): test_evento_ilegivel_nao_bloqueia_os_demais_da_pagina. Seis eventos, um com payload={}; os outros cinco são entregues, o cursor avança e failed=1. Deve falhar antes da correção com ValidationError.
- packages/cnes_domain/tests/test_outbox_dispatcher.py: test_conta_ilegiveis_da_pagina_como_falha.
- Caso com página inteiramente ilegível: o cursor avança.

**Arquivos**

- packages/cnes_infra/src/cnes_infra/control_plane_store/dynamodb_publication.py
- packages/cnes_domain/src/cnes_domain/control_plane/outbox.py
- packages/cnes_domain/src/cnes_domain/outbox/dispatcher.py
- packages/cnes_infra/tests/control_plane/
- packages/cnes_domain/tests/test_outbox_dispatcher.py

**Docs**

- docs/adr/0005-transactional-outbox.md:82-86 (ADR aceito: conferir em docs/adr/README.md se a regra é anotar em vez de reescrever)
- docs/architecture/run-saga.md (linha 87 da tabela e item #820 nas limitações, ~175)

**Riscos**

- Um item ilegível gera exit 1 a cada volta do cursor (alarme recorrente) até a correção manual. É intencional.
- Gates de cobertura de packages exigem 100% branch.
- _pending_outbox_event retorna Optional, então é preciso distinguir ilegível de não pendente sem passar da complexidade ou das 50 linhas.
- O fake de memória em packages/cnes_infra/tests/contracts/outbox_memory.py não precisa mudar com o default.
- formal/control_plane/Outbox.tla não modela decodificação; atualização é opcional e fora do escopo mínimo.

## #821

**Executado (#835).** Como planejado. O helper é `manifest.FencedSnapshotID`. Os testes do delta ficaram em `store_fence_test.go`, arquivo novo, e incluem o encadeamento opcional.

**Causa.** rawRequest (worker/outbox_adapter.go) usa SnapshotID=<job>-f<fence> quando Attempt>1. decodeRawEnvelope (drain.go) aceita as duas formas, mas validateConfirmation (delta/store.go:300-309) exige SnapshotID==JobID. Depois do aceite do servidor, ConfirmPending devolve confirmation_identity=invalid. Drain para no primeiro erro, então o envelope segura a fila e delta.db não registra o snapshot.

**Correção.** Opção B em versão mínima: um helper de uma função usado pelos três pontos. Não muda o contrato com o servidor, que já aceita o sufixo. ref.FencingToken já vem do envelope (pendingRef).

**Testes**

- apps/dump_agent_go/internal/worker/drain_test.go: TestSegundaTentativaConfirmadaPeloServidorEsvaziaAFila. Envelope com SnapshotID <job>-f<fence> e um segundo envelope atrás; a fila esvazia e ChainHead fica com o snapshot sufixado.
- internal/delta/store_test.go: confirmação aceita o sufixo do próprio fence e recusa o sufixo de outro fence.
- Opcional: delta subsequente encadeia em BaseSnapshotID sufixado.

**Arquivos**

- apps/dump_agent_go/internal/delta/store.go
- apps/dump_agent_go/internal/manifest/raw.go
- apps/dump_agent_go/internal/worker/drain.go
- apps/dump_agent_go/internal/worker/outbox_adapter.go
- apps/dump_agent_go/internal/worker/drain_test.go
- apps/dump_agent_go/internal/delta/store_test.go

**Docs**

- docs/architecture/edge-and-contracts.md:70-74 (remover a frase sobre a segunda tentativa e #821)

**Riscos**

- Fila já travada em campo: após o upgrade, o replay confirma. Se a lease já não valer, o upload tende a responder 409 e o envelope é descartado como obsoleto; delta.db fica atrás do servidor e o próximo delta deve cair em resync para full (inferido do código e da spec, não testado).
- store.go já tem 505 linhas; o gate de limites visto é só para Python, mas convém não crescer o arquivo.
- A entrega em campo depende de release do agente; o #280 indica nenhum agente instalado, o que reduz o risco.
- Rodar os gates Go (test, cobertura 65%, lint, dead-code).

## #822

**Executado (#839).** A migração não usa `bbolt.Compact`: cada registro é cifrado ao ser copiado para `delta.db.migrating`, que nunca recebe CPF em claro, e um rename troca os arquivos. O hash de conteúdo também é cifrado, então o risco de força bruta citado abaixo não se aplica ao arquivo copiado sem a chave. A cifra é AES-256-GCM determinístico e a chave fica em `secrets/delta_identity.dpapi`. Codec e migração estão em `delta/identity.go` e `delta/migrate.go`; a abertura passou para `delta/open.go`. O codec fica no `delta.Store`, não no `JobExecutor`. Uma escrita feita por versão anterior é detectada e refaz a migração. Sem a chave, a abertura falha com `delta_identity_key=`, não com `raw_committed_key=invalid`. O procedimento para perda da chave está em [dumpagent-install-windows.md](../../runbooks/dumpagent-install-windows.md).

**Causa.** rawIdentityKey (worker/outbox_adapter.go) serializa [CPF,CNES,CBO,TIPO_VINCULO,SUS] em JSON claro. Essa string é a Identity de rawRowKey e vira chave bbolt nos buckets raw_pending e committed de state/delta.db. computeChanges decodifica a chave para emitir os Deletes. No Unix a proteção é só 0600; no Windows é o DACL.

**Correção.** Opção A com migração M1. A compactação é obrigatória (bbolt.Compact para arquivo novo, RestrictStatePath, rename), porque as páginas livres guardam o CPF antigo. Injetar o codec de identidade no JobExecutor, já que rawProfile() hoje é global. Colocar codec e migração em arquivos novos (delta/identity.go e delta/migrate.go ou equivalentes). Sem a chave, falhar fechado, sem gravar em claro.

**Testes**

- internal/worker: TestDeltaDBNaoGuardaCPFEmClaro. CPF sintético 00000000191, ciclo com confirmação, varredura dos bytes de state/delta.db. Deve falhar antes da correção.
- Delete em ciclo delta reconstrói CPF, CNES, CBO, TIPO_VINCULO e SUS (incluindo null) a partir da chave cifrada.
- A mesma identidade produz a mesma chave entre reinícios, e um ciclo sem mudança gera delta vazio.
- Migração: banco com chaves legadas em committed e raw_pending é convertido sem perder a cadeia, e os bytes do arquivo não contêm o CPF.
- Falha da migração ou chave ausente não corrompe o banco original.

**Arquivos**

- apps/dump_agent_go/internal/worker/outbox_adapter.go
- apps/dump_agent_go/internal/delta/ (arquivos novos para codec e migração; store.go apenas se Open chamar a migração)
- apps/dump_agent_go/cmd/dumpagent/cmd_run.go
- apps/dump_agent_go/internal/worker/ (testes; helpers que montam JobExecutor precisam da chave)

**Docs**

- docs/architecture/edge-and-contracts.md:22-24 e :64
- docs/architecture/edge-and-contracts.md, linha de secrets/ (incluir a chave de identidade do delta)
- apps/dump_agent_go/CHANGELOG.md (opcional)

**Riscos**

- DPAPI é machine-scope: protege a cópia do arquivo, não contra admin da própria máquina. No Unix a chave fica 0600 ao lado.
- Perda da chave torna o estado ilegível (raw_committed_key=invalid); precisa de procedimento de reset e full.
- executor.go tem caminho delta legado com chaves 'CPF_PROF|...' (bucket pending); aparentemente sem uso em produção, confirmar antes de ignorar.
- O hash de conteúdo é SHA-256 sem chave de colunas que incluem CPF; brute force exige adivinhar nome, CNS e demais campos. Risco residual fora do escopo da issue.
- raw-spool continua com CPF em Parquet até o envio; fora do escopo.
- rawProfile é usado em vários pontos; a injeção toca testes existentes.

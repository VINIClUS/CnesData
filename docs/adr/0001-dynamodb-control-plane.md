# ADR 0001: DynamoDB como control plane

Este registro explica por que o estado de coordenação da plataforma fica no DynamoDB, o banco
chave-valor da AWS. Leia antes de criar uma entidade, um índice ou um padrão de consulta.

## Status e data

Aceita. Decisão de 2026-08-16, na spec de plano de dados (seção 2, "Decisões centrais"), que entrou
no repositório pelo [#89](https://github.com/VINIClUS/CnesData/pull/89). O adapter chegou em
2026-09-04, no [#132](https://github.com/VINIClUS/CnesData/pull/132).

## Contexto

Control plane é o registro que coordena o sistema: tenants (municípios), memberships (quem acessa
qual tenant), agentes, jobs, runs, versões de datasets e pointers (a versão publicada no momento).

Antes, esse registro ficava em PostgreSQL, removido no trabalho do
[#280](https://github.com/VINIClUS/CnesData/issues/280). A spec de agosto também previa SQLite
num perfil local, com o mesmo contrato. Esse perfil acabou: ver
[ADR 0004](0004-fim-do-perfil-local.md).

## Decisão

Usar DynamoDB, sem PostgreSQL nem RDS. O control plane fica em uma única tabela, modelada a partir
dos padrões de acesso (seção 8.2 da spec). No IaC, a tabela de canary (teste isolado) é separada. O
contrato que o domínio enxerga é o `ControlPlanePort`.

## Motivo (inferido, não registrado)

A spec declara "sem PostgreSQL/RDS" e não diz por quê. Não achamos comparação entre bancos em specs,
issues ou PRs. A inferência vem de duas evidências:

- A seção 8 (custo) da spec de operações trabalha com um envelope de USD 8 por mês e lista RDS
  entre o que não entra. Ela é de 2026-08-29, posterior à decisão. Portanto, veda o RDS por custo,
  mas não prova o motivo original nem registra uma alternativa comparada.
- A seção 8.1 da spec de plano de dados exige claim condicional (reservar um trabalho só se ninguém
  o pegou), fencing (um contador que barra quem perdeu a reserva) e compare-and-swap do pointer
  (trocar só se o valor ainda for o esperado). Escrita condicional do DynamoDB atende a isso.

## Consequências

### Boas

- O isolamento aparece na chave: `tenant_partition` cria a partição `TENANT#<hex>`.
- Os GSIs (índices secundários) servem para descobrir candidatos. Nas consultas de jobs e runs,
  `bounded_candidates` relê cada item na tabela base com leitura forte. O outbox relê à parte
  (`_pending_outbox_event`). A lista de tenants de um usuário só traz candidatos: a autorização
  relê a membership.
- Uma transação grava mudança de estado e evento juntos. Ver
  [ADR 0005](0005-transactional-outbox.md).
- Segundo o IaC (infraestrutura como código), a cobrança é `PAY_PER_REQUEST` (por uso), há
  recuperação a um ponto no tempo de 35 dias e proteção contra exclusão.
- O TTL em `expires_at` apaga itens vencidos. Pela spec, ele só faz limpeza e não decide se uma
  operação é válida.

### Ruins

- Uma transação aceita até 100 itens. `_validate_actions` recusa o excesso com `TRANSACTION_LIMIT`.
- São seis GSIs com projeção `ALL`: a escrita em item indexado replica o item inteiro no índice.
- O IaC limita a vazão a 100 unidades de leitura e 25 de escrita por segundo, na tabela e em cada
  GSI. Acima disso pode haver throttling (recusa por excesso).
- Não há consulta relacional nem ad hoc. Um novo padrão de acesso pede chave ou índice novo.
- Os testes dependem de emuladores: moto e DynamoDB Local (perfil `aws-test` do Compose).

## Fontes

- [Spec de plano de dados e orquestração][plano], seções 2, 8.1 e 8.2.
- [Spec de operações de produção][ops], seção 8.
- [Contrato `ControlPlanePort`][port].
- [Chaves][keys], [leitura de candidatos][codec] e [transações][tx].
- [Módulo OpenTofu do control plane](../../infra/opentofu/modules/control-plane/main.tf).
- [Compose de desenvolvimento](../../docker-compose.yml).
- [Itens compartilhados no DynamoDB](../architecture/runtime-coupling.md#itens-compartilhados-no-dynamodb).

[plano]: ../superpowers/specs/2026-08-16-parquet-data-plane-orchestration-design.md
[ops]: ../superpowers/specs/2026-08-29-cnesdata-production-operations-design.md
[port]: ../../packages/cnes_domain/src/cnes_domain/ports/control_plane.py
[keys]: ../../packages/cnes_infra/src/cnes_infra/control_plane/dynamodb_keys.py
[codec]: ../../packages/cnes_infra/src/cnes_infra/control_plane/dynamodb_codec.py
[tx]: ../../packages/cnes_infra/src/cnes_infra/control_plane/dynamodb_transaction.py

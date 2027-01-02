# Concessão de acesso ao dashboard (memberships)

## Visão geral

O acesso ao dashboard vem só de memberships: o usuário autentica (Cognito) e só enxerga os tenants em que tem uma
`Membership` `(tenant_id, user_id, role, oidc_issuer)`. O `central_api` relê a
membership na chave base a cada request (`auth/aws_oidc.py`); sem ela a
resposta é 403 `membership_not_active`.

Roles em uso: `gestor` (dono do tenant, inclusive billing) e `viewer`
(leitura).

## Perfil aws

A membership é o item `MEMBERSHIP` da tabela do control plane: chave base
`TENANT#<hex(tenant)>` / `MEMBERSHIP#<hex(user)>` e índice `gsi1` por usuário
(`USER#<hex(user)>` / `TENANT#<hex(tenant)>`). Cada componente é codificado em
hex UTF-8 por `dynamodb_keys.key_component`; nunca escreva essas chaves à mão.
Itens e chaves saem de `dynamodb_tenants.membership_item` e
`dynamodb_keys.membership_key`.

Caminhos de criação:

- **Tenant novo com billing:** `POST /api/v1/billing/accounts/{id}/tenants`
  cria tenant e a membership `gestor` do criador, com o `oidc_issuer` do token,
  na mesma transação.
- **Pedido de acesso:** o usuário pede o município e um `gestor` dele aprova no dashboard. A
  aprovação cria a membership `viewer`. Exige que o município já tenha um `gestor`.
- **Concessão manual** (primeiro gestor, usuário adicional, ou billing `disabled`): gravar a
  membership com o adapter, nunca com `put-item` escrito à mão. `user_id` é o
  `sub` do Cognito e `oidc_issuer` é o issuer exato do user pool.

```python
from datetime import UTC, datetime

import boto3

from cnes_domain.control_plane.entities import Membership
from cnes_infra.control_plane_store import DynamoDBControlPlane

now = datetime.now(UTC)
control = DynamoDBControlPlane(boto3.client("dynamodb"), "<tabela>", lambda: now)
control.put_membership(Membership(
    tenant_id="354130", user_id="<cognito-sub>", role="viewer",
    created_at=now, oidc_issuer="<issuer do user pool>",
))
```

Rodar com uma identidade que tenha `dynamodb:PutItem` na tabela do ambiente.
Em produção, a concessão é uma mudança de dados do ambiente: registrar quem,
quando e por quê no issue da operação.

## Semear o primeiro gestor

Sem `gestor`, ninguém decide os pedidos do município. Com billing ligado, o criador do tenant já
vira `gestor`. Nos demais casos, faça uma vez por município:

1. Confirme fora do sistema quem é a pessoa responsável e registre a autorização no issue da
   operação.
2. Obtenha o `sub` da conta. Ele é o atributo `sub` devolvido por:

   ```bash
   aws cognito-idp list-users --user-pool-id <pool> --filter 'email = "<e-mail>"' \
     --query 'Users[].Attributes[?Name==`sub`].Value'
   ```

   O resultado precisa ter exatamente um `sub`.
3. Confirme que o tenant existe. Sem ele, `/memberships` responde 503 para a pessoa.
4. Grave a membership com o script abaixo, com uma identidade que tenha `dynamodb:GetItem` e
   `dynamodb:PutItem` na tabela. Ele para se já houver membership, mas a gravação não é
   condicional: não rode duas concessões para a mesma pessoa ao mesmo tempo.

```python
from datetime import UTC, datetime

import boto3

from cnes_domain.control_plane import Membership
from cnes_infra.control_plane_store import DynamoDBControlPlane

now = datetime.now(UTC)
control = DynamoDBControlPlane(boto3.client("dynamodb"), "<tabela>", lambda: now)
tenant_id, user_id = "354130", "<cognito-sub>"
if control.get_tenant(tenant_id) is None:
    raise SystemExit("tenant=missing")
if control.get_membership(tenant_id, user_id) is not None:
    raise SystemExit("membership=exists")
control.put_membership(Membership(
    tenant_id=tenant_id, user_id=user_id, role="gestor",
    created_at=now, oidc_issuer="<issuer do user pool>",
))
```

5. Peça que a pessoa entre de novo e confira que `/api/v1/dashboard/memberships` traz o município
   com `role` igual a `gestor`.

Se a pessoa já for `viewer`, revogue a membership antes (seção abaixo) e repita o passo 4.

## Quem é o solicitante

O access token do Cognito não traz e-mail nem nome por padrão. Por isso a API consulta o
`userinfo` do emissor ao criar e ao decidir um pedido, uma vez e por até 3 segundos.

O e-mail só é usado se o Cognito o marcar como verificado. Para uma conta criada por
administrador, confira o atributo:

```bash
aws cognito-idp admin-get-user --user-pool-id <pool> --username <e-mail> \
  --query 'UserAttributes[?Name==`email_verified`].Value'
```

Se a consulta falhar ou o e-mail não estiver verificado, o pedido é criado com o campo nulo. O log
`oidc_userinfo_ignored reason=` diz o motivo da falha, sem dado pessoal. Um e-mail só não
verificado não gera log.

Com e-mail nulo, confirme a identidade por contato direto antes de aprovar. O nome não é
verificado, e o motivo é escrito pelo próprio solicitante: nenhum dos dois comprova quem ele é.

Sem resposta do emissor, `decided_by_name` também fica nulo, e a tela deve mostrar "não informado".
Quem decidiu continua registrado pelo `sub`.

## Teto de pedidos pendentes

Cada conta pode ter até 5 pedidos pendentes; o sexto recebe 409 `access_request_limit`. A contagem
usa o índice eventual: pedidos simultâneos podem passar um pouco do teto, e logo após uma decisão o
409 pode aparecer por alguns instantes. Pedido para
município sem `gestor` também conta e ninguém o decide pela API: semeie o gestor, ou remova o item
pelo acesso administrativo à tabela.

## O que fica guardado

| Dado | De onde vem | Quem vê |
|---|---|---|
| E-mail verificado e nome do solicitante | `userinfo` do emissor, na criação | `gestor` do município |
| Motivo | texto do solicitante | `gestor` do município |
| Datas do pedido e da decisão | relógio da API | solicitante e `gestor` |
| Nome de quem decidiu; sem nome, o e-mail verificado | `userinfo`, na decisão | `gestor` do município |
| `sub` do solicitante e de quem decidiu, e o emissor | token verificado | ninguém pela API |

- **Não há prazo de exclusão.** O pedido fica no DynamoDB até alguém apagá-lo, inclusive depois de
  decidido ou de a membership ser revogada. A API não consegue apagar: a role dela não permite.
- Cada decisão vira um item próprio de histórico, com o pedido inteiro (motivo, nome e e-mail). Um
  novo pedido não o apaga e mostra ao gestor a situação e a data da decisão anterior.
- Para apagar os dados de uma pessoa, remova, em cada município, o item `ACCESSREQ#` dela e os itens
  `ACCESSREQ_DECISION#` cujo `payload` traga o `user_id` dela. A chave do histórico é o
  `request_id`, então é preciso ler a partição do município e filtrar. Não há script para isso.
- Nome e e-mail são uma cópia do momento do pedido e não acompanham mudanças na conta.
- Um item apagado ainda pode ser recuperado do backup contínuo da tabela por 35 dias.
- O log da API leva só tenant, `request_id`, situação e o `sub` de quem decidiu.

## Revogação

1. Se a pessoa tiver um pedido pendente no município, peça a um `gestor` que o rejeite. Aprová-lo
   depois da revogação devolve o acesso.
2. Remova o item `MEMBERSHIP` da chave base. O acesso cai no próximo request, porque a membership é
   relida a cada chamada. A lista de tenants do usuário vem do `gsi1` e é sempre revalidada na
   chave base. Monte a chave com os mesmos helpers:

```python
import boto3

from cnes_infra.control_plane.dynamodb_keys import item_key, membership_key

boto3.client("dynamodb").delete_item(
    TableName="<tabela>", Key=item_key(*membership_key("354130", "<cognito-sub>")),
)
```

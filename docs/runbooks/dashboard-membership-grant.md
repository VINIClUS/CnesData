# Concessão de acesso ao dashboard (memberships)

## Visão geral

O acesso ao dashboard vem só de memberships. Não existe fluxo de pedido de
acesso nem aprovação por SQL: o usuário autentica (Cognito no perfil `aws`,
login local no perfil `local`) e só enxerga os tenants em que tem uma
`Membership` `(tenant_id, user_id, role, oidc_issuer)`. O `central_api` relê a
membership na chave base a cada request (`auth/aws_oidc.py`); sem ela a
resposta é 403 `membership_not_active`.

Roles em uso: `gestor` (dono do tenant, inclusive billing) e `viewer`
(leitura).

## Perfil local

O primeiro usuário e sua membership saem do bootstrap do profile local; ver
[local-profile.md](local-profile.md#primeiro-usuário):

```bash
docker compose exec central-api-local \
  python -m central_api.bootstrap --email gestor@epitacio.sp.gov.br --role gestor
```

Reexecutar com outro `--user-id` cria um segundo usuário no tenant do
`data_dir`.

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
- **Concessão manual** (usuário adicional, ou billing `disabled`): gravar a
  membership com o adapter, nunca com `put-item` escrito à mão. `user_id` é o
  `sub` do Cognito e `oidc_issuer` é o issuer exato do user pool.

```python
from datetime import UTC, datetime

import boto3

from cnes_domain.control_plane.entities import Membership
from cnes_infra.control_plane.dynamodb_adapter import DynamoDBControlPlane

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

## Revogação

Remover o item `MEMBERSHIP` da chave base revoga o acesso no próximo request,
porque a membership é relida a cada chamada. A lista de tenants do usuário vem
do `gsi1` e é sempre revalidada na chave base. Monte a chave com os mesmos
helpers:

```python
import boto3

from cnes_infra.control_plane.dynamodb_keys import item_key, membership_key

boto3.client("dynamodb").delete_item(
    TableName="<tabela>", Key=item_key(*membership_key("354130", "<cognito-sub>")),
)
```

# ADR 0008: Tenant só pela credencial

Registra de onde a API tira o tenant, que aqui é o município dono dos dados. Leia antes de criar
rota, token, certificado ou chave de armazenamento que envolva um tenant.

## Status e data

Aceita. O princípio é de 2026-08-16
([spec do plano de dados](
../superpowers/specs/2026-08-16-parquet-data-plane-orchestration-design.md),
seções 2.1 e 15.2). Está no código da API desde o PR
[#265](https://github.com/VINIClUS/CnesData/pull/265), de 2026-09-23, que fechou a issue
[#260](https://github.com/VINIClUS/CnesData/issues/260).

## Contexto

Antes do #265, o dashboard já conferia o tenant contra os tenants do usuário. O furo estava
no `TenantMiddleware`, que aceitava o header `X-Tenant-Id` de qualquer cliente, e em rotas de
agente como `GET /api/v1/agents/status`, que confiavam só no header (#260).

## Decisão

Header, corpo ou path sozinhos não definem o tenant.

- Dashboard: a pessoa se autentica com um token Bearer (Cognito). O `X-Tenant-Id` é apenas um
  pedido, conferido contra a membership (o vínculo entre usuário e município) no DynamoDB.
- Agente do município (edge): usa mTLS, em que o cliente também apresenta certificado. O tenant
  vem de uma extensão X.509 desse certificado. O proxy confiável repassa o certificado à API,
  que valida a cadeia, o serial ativo e a revogação.
- Antes de haver certificado, em `/provision/cert`, o tenant vem do access token do device flow
  (ativação em que uma pessoa autoriza o agente em outro dispositivo).

## Motivo

- #260: "Nenhuma credencial vincula o header ao chamador".
- [Spec de deployment](../superpowers/specs/2026-08-29-cnesdata-production-deployment-design.md):
  "A tenant claim, header, URL parameter, object key or GSI candidate can never grant access
  without the base membership check". Em resumo, nada disso dá acesso sem conferir a membership
  na tabela base.
- [Spec da ingestão raw](../superpowers/specs/2026-09-06-cnesdata-phase3-raw-ingestion-contract.md),
  seção 5: "JSON e headers de aplicação não concedem identidade".

## Consequências

### Boas

- Nas rotas `/api/v1/dashboard/`, `_authorize_tenant`
  ([`middleware.py`](../../apps/central_api/src/central_api/middleware.py)) responde 400
  `tenant_header_required` ou 403 `tenant_not_allowed`. Só depois de autorizar chama
  `set_tenant_id`. As rotas de descoberta (quem sou eu, minhas memberships) ficam de fora.
- Nas rotas de billing o `X-Tenant-Id` é opcional (`get_authorized_tenant`, em
  [`billing.py`](../../apps/central_api/src/central_api/routes/billing.py)). Quando vem, é
  conferido pelo mesmo `MembershipAuthorizer`
  ([`aws_oidc.py`](../../apps/central_api/src/central_api/auth/aws_oidc.py)).
- Numa conta de billing já existente, o dono é autorizado pela titularidade (`_check_owner`),
  mesmo sem o header, inclusive para revogar o acesso em
  `POST /api/v1/admin/billing/{id}/revoke`. Quem não é dono precisa do header e de ser
  administrador do tenant vinculado à conta. A transferência de titularidade sempre exige o header.
- A ativação de agente recebe o tenant no corpo, mas só o aceita depois de conferir a
  membership (`aws_activation_gate`, em
  [`activation.py`](../../apps/central_api/src/central_api/activation.py)).
- `require_agent_cert` e `edge_identity_from_cert`
  ([`agent_auth.py`](../../apps/central_api/src/central_api/http/agent_auth.py)) derivam a
  identidade do certificado verificado.
- Os dados são separados por tenant: partição `TENANT#...` no DynamoDB (`tenant_partition`) e
  objetos em `raw/<tenant>/...` (`_data_key`, em `services/raw_ingestion.py`).
- A negação de acesso cruzado ao serving do dashboard é testada em
  [`test_cross_tenant.py`](../../tests/integration/aws/test_cross_tenant.py). O teste cobre só
  esse caminho.

### Ruins

- Cada request autorizado do dashboard relê a membership no DynamoDB, sem cache no
  `MembershipAuthorizer`.
- Há exceções. `POST /api/v1/admin/raw-jobs/enqueue` usa o tenant do corpo, protegido por um
  token administrativo global (`require_admin_token`). Quem tem o token alcança qualquer
  tenant. Sem token configurado, a rota responde 503.
- A outra é `POST /api/v1/billing/accounts/{id}/tenants` (`routes/tenants.py`): recebe no
  corpo o id do tenant novo e autoriza pela conta de billing, não por membership nesse tenant.
- O tenant atual fica em um `ContextVar` (variável ligada ao contexto de execução), que não
  volta de uma dependência síncrona do FastAPI para o endpoint. As duas dependências do edge
  são síncronas, então as rotas usam a identidade recebida (`AgentCertIdentity` ou
  `EdgeIdentity`).
- O certificado chega à API em um header, que o proxy precisa sobrescrever. A prova de posse
  da chave privada também depende do proxy. A API só os aceita de um proxy confiável.
- O isolamento é feito pela aplicação. A spec de deployment, ao tratar dos canários de teste,
  registra que as roles de runtime em produção continuam cross-tenant (alcançam todos os
  tenants): o IAM não serve de segunda barreira.

## Fontes

- [Arquitetura, multi-tenancy](../architecture.md#multi-tenancy).
- Issue [#260](https://github.com/VINIClUS/CnesData/issues/260) e PR
  [#265](https://github.com/VINIClUS/CnesData/pull/265).
- [Spec do plano de dados](
  ../superpowers/specs/2026-08-16-parquet-data-plane-orchestration-design.md):
  seção 2.1 (na AWS, o tenant é resolvido por mapeamento no servidor) e 15.2.
- [Spec de deployment](../superpowers/specs/2026-08-29-cnesdata-production-deployment-design.md),
  seções 8 e 13.
- [Spec da ingestão raw](../superpowers/specs/2026-09-06-cnesdata-phase3-raw-ingestion-contract.md),
  seção 5.

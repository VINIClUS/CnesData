# ADR 0010: Dado pessoal só por rota autenticada

Registra por onde nome e CNS de profissional podem sair do sistema, e a exceção ao
[ADR 0008](0008-tenant-so-pela-credencial.md) para pedidos de acesso. Leia antes de criar rota,
exportação, log ou documento de serving que toque em dado de pessoa.

## Status e data

Aceita. Decisão do dono de 2027-01-02, no EPIC
[#895](https://github.com/VINIClUS/CnesData/issues/895). Nesta data nenhuma rota nominal nem de
pedido de acesso existe: o ADR vale para as que vierem.

## Contexto

O dashboard recebe só agregados. A API assina uma URL do S3 e o navegador baixa o documento de
`serving/`. Para conferir uma divergência, o gestor precisa saber de qual profissional se trata.
CPF, CNS e nome estão nos arquivos de `reconciliation/`, que o navegador não acessa.

Uma URL assinada funciona para quem a tiver, até expirar, e a API não vê o download.

Outro caso novo é o de quem ainda não tem acesso a nenhum município e quer pedir. Pelo ADR 0008, o
tenant vem da credencial, e essa pessoa não tem membership (o vínculo entre usuário e município).

## Decisão

### Dado pessoal

1. Nome do profissional e CNS mascarado, com só os 4 últimos dígitos, saem apenas por rota
   autenticada da `central_api`. Nunca por URL assinada do S3.
2. CPF e CNS completo nunca saem, nem em resposta, nem em exportação, nem em log. A API lê
   `reconciliation/` e descarta ou mascara esses campos antes de responder. CNS nulo ou com 4
   caracteres ou menos sai como `null`, porque a máscara o mostraria inteiro.
3. Só membro do tenant recebe a resposta: Bearer e membership conferidos, como no ADR 0008. A rota
   exige também o mesmo entitlement (direito de uso da assinatura) e a mesma retenção do serving,
   em [`serving_entitlement.py`](
   ../../apps/central_api/src/central_api/services/serving_entitlement.py).
4. Cada resposta nominal grava uma linha de log:
   `pii_access tenant_id= subject= route= run_id= rows=`. `subject` é o identificador opaco do
   usuário no token. Nome de pessoa e termo de busca não entram no log.
5. A resposta leva `Cache-Control: private, no-store`.
6. Busca por nome usa POST, com o termo no corpo.
7. `serving/` continua recusando dado pessoal. A guarda é `assert_no_pii`, em
   [`serving_pii.py`](../../apps/data_processor/src/data_processor/pipeline/serving_pii.py).

### Pedido de acesso: exceção ao ADR 0008

1. Um usuário autenticado que não é membro pode criar um pedido citando o município no corpo.
2. O município citado só endereça o pedido. Não concede acesso, não chama `set_tenant_id()` e não
   devolve dado do tenant.
3. A resposta é a mesma para município com e sem cadastro.
4. O acesso só nasce da membership criada quando o gestor do município aprova. Listar e decidir
   pedidos de um município exige ser gestor dele, conferido pela credencial.

## Motivo

- Registrado na decisão: o termo de busca vai por POST para não cair em log de acesso.
- Registrado na decisão: a resposta única para município sem cadastro evita revelar quem é cliente.
- Inferido, não registrado: pela rota, a API confere a membership e registra cada leitura. Com a
  URL assinada, ela só sabe que emitiu a URL.

## Consequências

### Boas

- Há um caminho só para dado pessoal, e ele deixa registro.
- O contrato de `serving/` e a guarda do processor não mudam.

### Ruins

- A API passa a ler os arquivos publicados e a responder ela mesma, em vez de delegar ao S3.
- A role da API precisa de `dynamodb:Query` nas partições de tenant. Ela continua alcançando todos
  os tenants: quem isola é a aplicação, como já diz o ADR 0008.
- Com `Query`, a role enumera, sem conhecer a `sk`, memberships, certificados e projeções de refresh
  token (só o hash) de cada tenant.
- A API não faz `Query` na partição global `TENANT#_GLOBAL`, que guarda a outbox e a auditoria de
  billing de todos os tenants. Os padrões do `Query`, de `TENANT#2*` a `TENANT#7*`, cobrem todo
  tenant válido e a deixam de fora. Ler ou gravar nela continua exigindo a `sk` exata.
- Qualquer usuário autenticado consegue gravar um pedido na partição de um município, inclusive
  de um sem cadastro, que não tem gestor para decidir.

### Limites conhecidos

- **O log pode se perder.** Na VPS ele fica no `json-file` do container, com 3 arquivos de 10 MB
  ([`compose.yaml`](../../deploy/api/compose.yaml)). A rotação apaga o mais antigo, e recriar o
  container apaga todos. Não há cópia durável, então ele não serve como trilha de auditoria.
- O log conta linhas, não diz quais profissionais foram vistos.
- `assert_no_pii` confere o nome do campo, não o valor. Dado pessoal em um campo de nome comum
  passaria.
- Depois da resposta, o sistema não controla cópia, captura de tela ou arquivo exportado.

## Fontes

- EPIC [#895](https://github.com/VINIClUS/CnesData/issues/895) e issue
  [#896](https://github.com/VINIClUS/CnesData/issues/896).
- [Especificação da interface](../superpowers/specs/2027-01-02-interface-cnesdata-pen.md), seções
  "Decisões do dono" e "Backend".
- [ADR 0008](0008-tenant-so-pela-credencial.md).
- [Acoplamento em runtime](../architecture/runtime-coupling.md#permissões-o-iac-da-api-não-cobre-tudo).

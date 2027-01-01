# Entradas do OpenTofu de prod e gates da promoção

A promoção de prod (Jenkins, issue #691) roda o `env/prod` com um tfvars real e uma única
entrada por release. O tfvars real é privado e fica fora deste repositório, que é público. O
Jenkins recebe esse arquivo como a credencial secret file `prod-tfvars`, na pasta `cnesdata-prod`.

```bash
tofu -chdir=infra/opentofu/env/prod plan -input=false -lock-timeout=120s \
  -var-file="$PROD_TFVARS" -var image_digest=sha256:<64hex> -out=<plano>
```

No repositório ficam só os exemplos `env/prod/prod.tfvars.example.json` e
`env/deployer/deployer.tfvars.example.json`.

- Têm as mesmas chaves e a mesma estrutura do real.
- Todo identificador real vira placeholder de forma válida: a conta `111122223333` (inclusive em
  nomes de bucket), UUIDs `00000000-0000-4000-8000-…`, o hash e a data da CRL e o ID da
  distribuição.
- `scripts/opentofu/check_prod_inputs_privacy.py <prod.tfvars.json privado>` falha se um
  identificador dos tfvars privados aparecer em arquivo público.
  - Lê também os irmãos `deployer.tfvars.json` e `prod-pinned.tfvars.json`, quando existem.
  - O `prod_gates.sh` roda essa checagem antes do tofu, com o tfvars passado ao gate.
  - Para rodar à mão antes de commitar um exemplo:
    `python3 -I scripts/opentofu/check_prod_inputs_privacy.py <privado>/prod.tfvars.json`.
  - Fica fora da suíte nativa, que não aceita skip.
- Os testes nativos garantem que o exemplo cobre todas as variáveis da raiz, menos `image_digest`.
- Os testes também planejam o exemplo com mocks. O plan avalia as validações das variáveis; o
  `tofu validate -var-file` ignora os valores e não as avalia.

Nenhum tfvars é carregado automaticamente. Sem `-var-file`, o plan falha porque
`shared_outputs` é obrigatório; ele nunca cai em nulls.

## Origem dos valores de `prod.tfvars.json`

Base de todos os valores: as variáveis do último apply real do `env/prod`.

- Foi o apply local de recuperação da S58, em 2026-12-14T14:43Z.
- O plan de reconferência às 14:44Z deu 0 mudanças.
- O código de infra desse apply é idêntico ao de `develop` 4e97880b, ao do `main` da S58
  (afaa2689) e ao da S57 (e6e8a638).
- As entradas de fase são as da phase A da S58, aplicadas pelo run 49295102201.

| Variável | Valor | Origem |
|---|---|---|
| `shared_outputs` | catálogo schema 2 da conta de prod | variáveis do apply de 14:43Z, sem `github.host_deploy_role_arn` (saiu no R4) |
| `processor_unit_routing` | `release` | decisão do #691: a SFN roda a unit registrada no mesmo apply |
| `processor_active_unit_task_definition_arn` | `null` | o vivo é `processor-unit:3`, usado só na variante fixa |
| `processor_retained_unit_task_definition_arns` | `[]` | o vivo é `[processor-unit:3]`; nos dois roteamentos, a policy autoriza a família |
| `demo_seed` | `null` | `null` no apply vivo; o bloco não existe em prod |
| `scheduler_recovery_task_definition_arn`, `scheduler_audit_task_definition_arn` | `null` | `null` no apply vivo; nenhum schedule existe |
| `image_digest` | por release | o vivo é `sha256:561d43af…` (task definitions `:55`), não fica no arquivo |

A variante fixa (`prod-pinned.tfvars.json`, também privada) reproduz o roteamento vivo da S58 e
difere do `prod.tfvars.json` em três chaves:

- não tem `processor_unit_routing`, que fica no default `pinned`;
- `processor_active_unit_task_definition_arn` é `processor-unit:3`;
- `processor_retained_unit_task_definition_arns` é `[processor-unit:3]`.

Ela é a entrada do apply IAM do dono e do Gate A. A troca de roteamento para `release` fica para o
primeiro promote pelo Jenkins, com input e smoke.

## Apply IAM do dono, antes do Gate A

A role do Jenkins não escreve IAM nenhum, e uma release não muda nenhum `aws_iam_*`. Para isso, as
duas policies que citavam revisões de task definition passaram a autorizar a família inteira, nos
dois roteamentos:

- `step_functions_ecs`: `ecs:RunTask` em `task-definition/cnesdata-prod-processor-unit:*`;
- `canary_verifier_run_task`: `ecs:RunTask` em `task-definition/cnesdata-prod-processor-audit:*`.
  Essa policy saiu no R4 (ver abaixo); hoje só a `step_functions_ecs` cita task definition.

Isso substitui a união exata de revisões (`candidate unit ∪ retained`) de
`docs/superpowers/specs/2026-10-31-step-functions-iam-amendment.md` e
`docs/superpowers/specs/2026-11-01-step-functions-iam-closure.md` (decisão do #691).

A troca da lista exata para a família é feita uma vez, pelo dono, com credencial de owner e o
`prod-pinned.tfvars.json`:

```bash
tofu -chdir=infra/opentofu/env/prod plan -input=false -lock-timeout=120s \
  -var-file=<privado>/prod-pinned.tfvars.json -var image_digest=<digest vivo> \
  -out=<privado>/dono.tfplan
```

O plan desse apply tem exatamente dois `update`, ambos em `policy`:

- `module.processing.aws_iam_role_policy.step_functions_ecs[0]`;
- `module.processing.aws_iam_role_policy.canary_verifier_run_task[0]`.

A SFN continua em `processor-unit:3`, e nenhuma task definition muda.

Esse apply já foi feito. O snapshot offline do estado vivo e o teste que o compara com o código
estão na seção do R4, abaixo.

O checkout do apply do dono, dos gates e da promoção é feito com `umask 022` (arquivos 0644), como
no CI. O zip da lambda `module.athena.aws_lambda_function.cutoff` grava o modo dos arquivos. Num
checkout 0664, o `source_code_hash` muda e o plan traz um update dessa lambda. O snapshot ignora
esse atributo.

Ordem: apply do `env/deployer` (root), apply IAM do dono (root, `prod-pinned`), Gate A, Gate B.

## Remoção do IAM do delivery antigo (R4)

Em 2026-12-16 o CD de prod passou para o Jenkins. As roles do canary e do fence de promoção do
delivery antigo (GitHub Actions) ficaram sem consumidor. Nenhum destes as assume ou as
lê: `Jenkinsfile.promote`, `deploy/ci/promote.sh`, `env/deployer`, a API e o processor em runtime.

O R4 tira do código:

- as roles do canary e do fence;
- as variáveis `canary_release_id`, `canary_trusted_principal_arn`, `canary_storage_enabled`,
  `static_promotion`, `mode_canary` e `ecr_promotion`;
- o campo `shared_outputs.github.host_deploy_role_arn`.

O armazenamento do canary (`cnesdata-prod-canary`: a tabela DynamoDB e o bucket com object lock
COMPLIANCE) fica por enquanto. O `env/prod` passa `canary_storage_enabled = true` fixo. A remoção
dele é um passo à parte: tira `prevent_destroy` e `deletion_protection_enabled` e espera a
retenção dos objetos. Cada objeto fica travado 1 dia a partir da escrita, e o lifecycle de
`audit/` expira versões atuais e antigas em 2 dias. A última escrita possível é do delivery antigo.

`resource_changes` esperados no plan contra o vivo, todos `delete` e só IAM (11):

- `module.processing.aws_iam_role_policy.canary_verifier_run_task[0]`;
- `module.runtime_iam.aws_iam_role.canary_task[0]`;
- `module.runtime_iam.aws_iam_role.canary_execution[0]`;
- `module.runtime_iam.aws_iam_role.canary_seeder[0]`;
- `module.runtime_iam.aws_iam_role.canary_verifier[0]`;
- `module.runtime_iam.aws_iam_role.promotion_fence_operator[0]`;
- `module.runtime_iam.aws_iam_role_policy.canary_task[0]`;
- `module.runtime_iam.aws_iam_role_policy.canary_execution[0]`;
- `module.runtime_iam.aws_iam_role_policy.canary_seeder[0]`;
- `module.runtime_iam.aws_iam_role_policy.canary_verifier[0]`;
- `module.runtime_iam.aws_iam_role_policy.promotion_fence_operator[0]`.

Fora isso, só dois recursos diferem do snapshot, em update in-place:

- a policy inline da API (`module.runtime_iam.aws_iam_role_policy.api[0]`, #280), em `policy`. Já
  está em prod, segundo o registro da #280 de 2026-12-17; o snapshot é anterior a ela;
- o filtro de métrica
  `module.observability.aws_cloudwatch_log_metric_filter.processor["processor-degraded"]` (#846),
  em `pattern`. Pendente em prod; os passos do dono estão abaixo.

O teste nativo `test_plano_contra_o_vivo_so_destroi_o_iam_antigo_e_atualiza_o_declarado` prova essa
diferença offline, não o estado de prod:

- compara o plan de produção do código atual com o snapshot
  `tests/production/infra/_live_plan_digests.json`;
- esse arquivo guarda o sha256 dos valores planejados de cada recurso, gerados com os mesmos mocks
  a partir do código aplicado em prod (`develop` d1a740b6, roteamento `release`);
- depois do apply do R4, quem mudar o `env/prod` regenera o snapshot a partir do código então
  aplicado.

Filtro da #846: a role do Jenkins não tem `logs:PutMetricFilter`, e a guarda do plano aceita
`update`. Sem ação do dono, o promote falha só no `apply`, depois da aprovação, e as task
definitions e a state machine podem já ter mudado. O promote com `RELEASE_TREE` falha igual, porque
o HCL vem do HEAD do `main` ([rollback.md](rollback.md)).

Antes da release no `main`, o dono escolhe:

- aplicar o filtro em `env/prod`, no commit a lançar e com o digest vivo. O plan deve ter um único
  `update`, nesse endereço. Faça a release em seguida: até ela chegar ao `main`, qualquer promote
  tentaria reverter o filtro e falharia;
- ou conceder `logs:PutMetricFilter` à role do Jenkins no `env/deployer`, só no log group
  `/ecs/cnesdata-prod-processor`. O próprio promote aplica o filtro.

A guarda do plano (`deploy/plan_guard.py`) recusa todo `delete`. A role do Jenkins nega todo verbo
de escrita de IAM (`DenyIamWrites` do `env/deployer`). Liberar delete na guarda não bastaria. O
apply é único, manual e com credencial de dono.

O plan, o apply e os `show -json` trazem ARNs com a conta: valores destruídos, o diff de
`freeze_excluded_role_arns` e as saídas impressas no fim do apply. Por isso tudo o que o tofu
escreve vai para arquivos em `<privado>`, como em `scripts/opentofu/prod_gates.sh` e
`deploy/ci/promote.sh`. Na tela ficam só o digest do `live-digest`, as linhas do `plan_guard`, a
linha `Apply complete!` e os códigos de saída. Se um passo falhar, o log fica em `<privado>` para o
dono ler fora do transcript de qualquer agente.

`<privado>` é o diretório dos tfvars privados, fora do repositório e com modo 0700. O checkout
continua com `umask 022` por causa do zip da lambda cutoff (seção anterior). Com esse umask, o
`r4.tfplan` e o `r4.json` sairiam 0644. Por isso os comandos abaixo rodam com `umask 077`, e o
0700 do diretório protege qualquer arquivo que escape do umask.

1. Merge do R4 no `main`. Até o passo 5, todo promote do Jenkins para no `plan_guard`, com
   `reason=delete`.
2. Tirar as chaves `canary_release_id`, `canary_storage_enabled`, `canary_trusted_principal_arn`,
   `static_promotion`, `mode_canary` e `ecr_promotion`, e o campo
   `shared_outputs.github.host_deploy_role_arn`, de três lugares:
   - do `prod.tfvars.json` privado;
   - do `prod-pinned.tfvars.json` privado;
   - da credencial secret file `prod-tfvars` do Jenkins, na pasta `cnesdata-prod`.

   Uma chave que sobra gera só o warning `Value for undeclared variable`, e o tofu descarta o
   atributo a mais do objeto.
3. No commit do `main`, num checkout feito com `umask 022`, planejar com o digest vivo e passar o
   plano na guarda:

   ```bash
   umask 077
   priv=<privado>
   install -d -m 0700 "$priv"
   root=infra/opentofu/env/prod
   export TF_DATA_DIR="$priv/tofu-data"
   tofu -chdir="$root" init -input=false -lockfile=readonly -reconfigure \
     -backend-config="bucket=${CNESDATA_TOFU_BACKEND_BUCKET}" -backend-config=region=us-east-2 \
     > "$priv/r4.init.log" 2>&1; echo "init_exit=$?"
   tofu -chdir="$root" show -json > "$priv/state.json" 2> "$priv/r4.show-state.log"
   live="$(python3 -I scripts/opentofu/prod_gates.py live-digest "$priv/state.json")"
   echo "live_digest=${live}"
   tofu -chdir="$root" plan -input=false -no-color -lock-timeout=120s \
     -var-file="$priv/prod.tfvars.json" -var "image_digest=${live}" -out="$priv/r4.tfplan" \
     > "$priv/r4.plan.log" 2>&1; echo "plan_exit=$?"
   tofu -chdir="$root" show -json "$priv/r4.tfplan" > "$priv/r4.json" 2> "$priv/r4.show-plan.log"
   python3 -I deploy/plan_guard.py "$priv/r4.json"
   ```

   - `init_exit` e `plan_exit` têm de ser 0.
   - A guarda sai com 1 e lista exatamente os 11 endereços acima, cada um com
     `plan_change action=delete` e `plan_guard=refused … reason=delete`.
   - A única outra linha aceita é a do #280, se o commit já o tiver:
     `plan_change action=update address=module.runtime_iam.aws_iam_role_policy.api[0]`, sem
     recusa. O mesmo apply do dono leva a policy da API. Qualquer outra linha `plan_change`
     invalida o plano.
   - O plano também muda saídas, e isso é esperado: `freeze_excluded_role_arns` perde as 5 roles
     do canary e do fence, e `static_promotion_iam_contract` e `mode_canary_capabilities` deixam
     de existir. Isso fica no `r4.plan.log` e não vai para a tela.
4. Aplicar o plano salvo, no mesmo shell:

   ```bash
   tofu -chdir="$root" apply -input=false -no-color -lock-timeout=120s "$priv/r4.tfplan" \
     > "$priv/r4.apply.log" 2>&1; echo "apply_exit=$?"
   grep -E '^Apply complete!' "$priv/r4.apply.log"
   ```

   Esperado: `apply_exit=0` e `Apply complete! Resources: 0 added, 0 changed, 11 destroyed.`
   Com o #280: `0 added, 1 changed, 11 destroyed.`
5. Plan de reconferência com o mesmo tfvars e o mesmo digest:

   ```bash
   tofu -chdir="$root" plan -input=false -no-color -lock-timeout=120s \
     -var-file="$priv/prod.tfvars.json" -var "image_digest=${live}" -out="$priv/r4-check.tfplan" \
     > "$priv/r4-check.plan.log" 2>&1; echo "plan_exit=$?"
   tofu -chdir="$root" show -json "$priv/r4-check.tfplan" > "$priv/r4-check.json" \
     2> "$priv/r4-check.show-plan.log"
   python3 -I deploy/plan_guard.py "$priv/r4-check.json"
   ```

   Esperado: `plan_exit=0` e só `plan_guard=accepted no-op=113`. Depois disso, o Jenkins volta a
   promover.

Rollback depois do passo 2:

- Um promote com `RELEASE_TREE` de uma release anterior ao R4 continua funcionando. Ele troca só
  as imagens e o dist; o HCL vem do HEAD do `main`, que já tem o R4 ([rollback.md](rollback.md)).
- Reverter o R4 no `main` não funciona. Com o tfvars já limpo, o plan falha, porque o tipo antigo
  de `shared_outputs` exige `github.host_deploy_role_arn`.
- Se a credencial `prod-tfvars` ainda tiver as chaves antigas, o plan do código revertido recria o
  IAM do canary. A guarda recusa esse create, e o `DenyIamWrites` também. Voltar o IAM do canary
  pediria um apply de dono.

## Saídas consumidas pela promoção

- `api_runtime_config`: mapa string→string do `config.json` da API.
  - Deriva de `module.processing.runtime_environment` sem `BILLING_MODE`, `TMPDIR` e
    `PYTHONDONTWRITEBYTECODE`, mais OIDC (`module.cognito`), `AUTH_MODE` e
    `AWS_SERVING_URL_TTL_SECONDS`.
  - Registro de agentes (#280): `AUTH_CA_CERT_PATH`/`AUTH_CA_KEY_PATH` apontam para
    `/run/app-secrets/agent-ca.{crt,key}`, diretório read-only que o host monta no container;
    `AUTH_DEVICE_VERIFICATION_URI` é o `/activate` do dashboard no apex;
    `TRUSTED_PROXY_CIDRS` é o /32 do Caddy na rede Docker `cnesdata`. O IP é fixo
    (`ipv4_address: 10.241.73.250` no compose do Caddy no host, fora do pool `10.241.73.0/25`, e
    `caddy_ip` no inventário). Rede ou Caddy recriado com outro IP faz o `agent_auth` ignorar
    `X-SSL-Client-Cert`, e todo agente recebe 401. Sem os dois PEM
    legíveis pelo uid 10001, o lifespan da API falha no boot: o host monta antes do promote.
  - O JSON compacto com chaves ordenadas (`json.dumps(sort_keys=True, separators=(",", ":"))`,
    sem newline final) reproduzia o config vivo da S57 (sha256 `fc4444a3…`) até as chaves de
    registro de agentes.
  - O fixture `tests/production/infra/_api_runtime_config_live.json` é esse config com conta,
    subnet, security group e user pool trocados por placeholders.
- `dashboard_bucket_name`, `cloudfront_distribution_id`, `processor_repository_uri`.

## Root `env/deployer`

O root tem state próprio no mesmo bucket do state de prod, com a chave
`cnesdata/deployer/opentofu.tfstate` e `use_lockfile`. Ele cria:

- a role `cnesdata-prod-promotion`;
- o profile Roles Anywhere `cnesdata-prod-promotion`;
- quatro policies gerenciadas `cnesdata-prod-promotion-{state,plan,apply,guard}`.

E adota do state do delivery (#691), pelos blocos `import` de `imports.tf`, a identidade da API:

- o trust anchor `cnesdata-prod-ra-ca`, da CA que emite os certs da API e do Jenkins;
- a role `cnesdata-prod-api`, usada pela API via `credential_process` e pelo timer
  `app-credentials-refresh`;
- o profile Roles Anywhere `cnesdata-prod-api`.

Não há permissions boundary nem criação de role: nenhum fluxo da promoção cria ou altera IAM.

Entradas do `deployer.tfvars.json` privado:

| Variável | Origem |
|---|---|
| `api_identity.trust_anchor_id` | último segmento de `shared_outputs.roles_anywhere.trust_anchor_arn`; ID do import |
| `api_identity.profile_id` | último segmento de `shared_outputs.roles_anywhere.profile_arn`; ID do import |
| `api_identity.ca_certificate_pem` | `ca_certificate_pem` do tfvars do delivery, byte a byte, com o newline final; PEM público |
| `api_identity.crl_next_update` | `shared_outputs.roles_anywhere.crl.next_update` |
| `state.bucket_name` | `shared_outputs.storage.state_bucket_name` |
| `state.kms_key_arn` | `shared_outputs.kms_key_arn`; dá a conta dos ARNs montados no root |
| `static_web.bucket_name` | `cnesdata-prod-static-web`, do state do `env/prod` |
| `static_web.distribution_id` | ID da distribuição, do state do `env/prod` |
| `static_web.origin_access_control_id` | ID do OAC, do state do `env/prod` |
| `static_web.certificate_arn` | certificado ACM em us-east-1, do state do `env/prod` |
| `cognito_user_pool_arn` | user pool do CnesData, do state do `env/prod` |

Os três últimos existem porque esses recursos têm nome por ID, e um prefixo não os escopa.

A trust policy aceita só `rolesanywhere.amazonaws.com` no trust anchor adotado, com
`aws:PrincipalTag/x509Subject/CN = cnesdata-jenkins` e `aws:SourceAccount` da conta. O cert do
Jenkins precisa sair da mesma CA do trust anchor, com esse CN.

### Identidade da API

A configuração reproduz a que o delivery antigo criou no seu `roles-anywhere.tf`:

- trust anchor habilitado, com fonte `CERTIFICATE_BUNDLE` e o PEM público da CA;
- role com `max_session_duration = 3600` e sem descrição. A trust aceita só
  `rolesanywhere.amazonaws.com` no trust anchor adotado, com `aws:SourceAccount` da conta, CN
  `cnesdata-prod-api`, SAN URI `spiffe://cnesdata/prod/api` e `aws:CurrentTime` antes de
  `api_identity.crl_next_update`;
- profile habilitado, só com essa role, `duration_seconds = 3600` e
  `accept_role_session_name = false`.

Os três usam o provider `aws.identity`, sem `default_tags`: o delivery os criou sem tags, e as
tags padrão fariam do import um update. Os três têm `prevent_destroy`.

Policies da role da API, cada uma com um dono só:

- a inline `cnesdata-prod-api-runtime` é do `env/prod`
  (`module.runtime_iam.aws_iam_role_policy.api`); este root não declara policy nem attachment
  nessa role. Cada statement dela serve uma chamada de rota listada em
  `tests/production/infra/_api_route_calls.json` (gerado pelo trace em moto de
  `apps/central_api/tests/routes/test_iam_route_trace.py`; `UPDATE_API_ROUTE_CALLS=1` regrava).
  Como a role da promoção nega escrita IAM (`DenyIamWrites`), mudar essa policy pede o apply IAM
  do dono antes do próximo promote, com o plan de um único `update` em `policy` desse endereço;
- a policy do freeze do Budget (personal-infra-live) é anexada pela própria ação do Budget quando
  ela dispara, fora do tofu.

Renovação da CRL: a trust da role da API vence no `next_update` da CRL. A cada CRL nova, o dono
troca `api_identity.crl_next_update` pelo `next_update` novo e aplica este root antes do
`next_update` anterior. O plan tem um único `update`, em `aws_iam_role.api`, só no
`assume_role_policy`. Sem esse apply, a API perde a role quando a data passa. Antes da adoção,
o apply do delivery fazia isso pelo `crl_handoff`.

Permissões:

- **state:**
  - leitura e escrita do state e do `.tflock` do `env/prod`;
  - `ListBucket` só nos prefixos `cnesdata/prod/opentofu.tfstate*` e `env:/*`;
  - KMS do state via S3;
  - nada no state do próprio deployer.
- **crane copy:** push no repositório ECR `cnesdata-prod-processor`.
- **dashboard:**
  - `GetObject`, `GetObjectVersion` e `PutObject` no bucket estático, sem delete;
  - `CreateInvalidation` e `GetInvalidation` na distribuição.
- **plan, por ARN:** as leituras de refresh de cada tipo do `env/prod` ficam em statements por
  serviço, com ARN de conta e região:
  - `cnesdata-prod-*` para buckets (com `s3:ListTagsForResource`), tabelas, ECR, cluster e task
    definitions, regras, schedules, roles, Lambda, log groups `/ecs/cnesdata-prod-*`, workgroups,
    tópicos SNS, funções CloudFront e o web ACL (us-east-1);
  - ARN exato para a state machine, a distribuição, o OAC, o certificado e o user pool.
- **plan, sem escopo de recurso (`PlanGlobalReads`):** só a lista global que a role de plan da
  esteira provou com simulação de IAM ao vivo:
  - `ec2:Describe*` de VPC, subnets, SGs, regras, IGW, rotas, endpoints, prefix lists e ACLs:
    essas leituras não aceitam ARN de recurso;
  - `acm:ListCertificates`, `logs:DescribeLogGroups`, `cloudwatch:DescribeAlarms` e
    `cloudwatch:DescribeAlarmHistory`: listagens da conta;
  - `ecs:DescribeTaskDefinition` e `cognito-idp:DescribeUserPoolDomain`: não aceitam ARN de
    recurso (o domínio é consultado pelo nome, não pelo pool);
  - `cloudwatch:ListTagsForResource`: global como na esteira, que só o provou assim; escopar por
    ARN de alarme fica para quando o Gate A com a role do Jenkins puder confirmar;
  - `states:ValidateStateMachineDefinition`: valida a definição no plan, sem recurso.
- **apply de release:**
  - `ecs:RegisterTaskDefinition` em `*`, como na esteira: o IAM avalia `*` nessa ação;
  - `ecs:TagResource` só com `ecs:CreateAction = RegisterTaskDefinition`;
  - `PassRole` das roles de task para `ecs-tasks`;
  - `states:UpdateStateMachine` só em `stateMachine:cnesdata-prod`, com `PassRole` da role
    step-functions para `states`.
- **deny:**
  - qualquer IAM na própria role e nas próprias policies;
  - todo verbo de escrita de IAM (`Create*`, `Put*`, `Delete*`, `Attach*`, `Update*`, `Tag*` e o
    resto), em qualquer recurso; `iam:PassRole` e as leituras ficam de fora;
  - qualquer ação S3 no bucket de evidência `cnesdata-prod-evidence-*` do personal-infra;
  - escrita de Roles Anywhere;
  - `sts:AssumeRole*`.

Mudanças do `env/prod` fora de uma release precisam de apply com credencial de dono, porque a role
recebe `AccessDenied`. Exemplos: qualquer mudança de IAM, Cognito, CloudFront ou buckets.

Apply (dono, com credencial de owner e aprovação de escopo):

```bash
export TF_DATA_DIR=<diretório privado vazio>
tofu -chdir=infra/opentofu/env/deployer init -input=false -lockfile=readonly \
  -backend-config="bucket=${CNESDATA_TOFU_BACKEND_BUCKET}" -backend-config=region=us-east-2
tofu -chdir=infra/opentofu/env/deployer plan -input=false \
  -var-file=<privado>/deployer.tfvars.json -out="${TF_DATA_DIR}/deployer.tfplan"
tofu -chdir=infra/opentofu/env/deployer apply "${TF_DATA_DIR}/deployer.tfplan"
tofu -chdir=infra/opentofu/env/deployer output
```

O primeiro apply depois da adoção só importa: `3 to import, 0 to add, 0 to change, 0 to
destroy`. Qualquer outra linha, inclusive update de tags, de `source` ou de trust, é divergência
entre o tfvars privado e o tfvars do delivery: parar e corrigir o tfvars. Depois desse apply, os
três endereços saem do state do delivery (`tofu state rm`) antes de qualquer destroy dele.

`role_arn`, `profile_arn` e `trust_anchor_arn` vão para `CNESDATA_RA_ROLE_ARN`,
`CNESDATA_RA_PROFILE_ARN` e `CNESDATA_RA_TRUST_ANCHOR_ARN`; o `trust_anchor_arn` sai do anchor
adotado. A role entra na lista `freeze_role_arns` do Budget.

## Gates com credencial real

O `scripts/opentofu/prod_gates.sh <gate> <tfvars> [digest]` usa a credencial AWS do ambiente, de
preferência a da role do Jenkins via `aws-ra-env`. Ele:

- recusa chamada incompleta antes do tofu;
- roda `check_prod_inputs_privacy.py` no tfvars dado e para se houver vazamento;
- faz init com `-lockfile=readonly`;
- lê o digest vivo do state;
- planeja com o tfvars dado;
- imprime só o resumo: `resource_changes[].change.actions` por endereço, a contagem e o
  resultado; na comparação do config, só o nome das chaves divergentes, nunca o valor;
- grava a saída do tofu em `${GATES_WORKDIR}/<gate>.<passo>.log`, sem imprimir, porque o plan
  traz conta, subnets, SG e pool; se um passo falha, imprime só `error tofu=<passo> log=<arquivo>`.

Variáveis: `GATES_WORKDIR` (diretório privado vazio), `CNESDATA_TOFU_BACKEND_BUCKET`,
`CNESDATA_LIVE_CONFIG` (só no Gate A, o `config.json` vivo privado) e opcionalmente
`CNESDATA_AWS_REGION` e `CNESDATA_TOFU_BACKEND_KMS_KEY_ID`. Os dois gates rodam no head do PR,
depois do apply IAM do dono.

Gate A, com a variante fixa no digest vivo:

```bash
GATES_WORKDIR=<privado>/gate-a CNESDATA_LIVE_CONFIG=<privado>/s57-config.json \
CNESDATA_TOFU_BACKEND_BUCKET=<bucket do state> \
  scripts/opentofu/prod_gates.sh gate-a <privado>/prod-pinned.tfvars.json
```

Esperado:

- `live_digest=sha256:561d43af…`;
- `summary add=0 change=0 destroy=0`;
- nenhuma linha `output actions=`: o apply do dono já grava `api_runtime_config` e
  `dashboard_bucket_name` no state;
- `gate=a result=pass`;
- `config result=pass`.

Gate B, com o tfvars de release e outro digest (por exemplo o processor da S57,
`sha256:18f1ecef58dc171ac6dc9d212d948c39fae4385a04780524e3a34a1166c2bf96`):

```bash
GATES_WORKDIR=<privado>/gate-b CNESDATA_TOFU_BACKEND_BUCKET=<bucket do state> \
  scripts/opentofu/prod_gates.sh gate-b <privado>/prod.tfvars.json sha256:<digest diferente do vivo>
```

Mudanças aceitas no Gate B, e só elas:

- `delete,create` das 3 `aws_ecs_task_definition`, mudando só `container_definitions` e com a
  imagem no digest pedido. No replace, o plan também mostra `ipc_mode` e `pid_mode` de `""` para
  null e `tags` entre `{}` e null: é o vazio do provider, e o gate aceita só isso, só nessas 3;
- `update` da `aws_sfn_state_machine.processor[0]`, só em `definition` (mudança em `tags` ali
  recusa).

Qualquer `aws_iam_*`, ou qualquer outra mudança, falha com `problem …`.

Depois do primeiro apply, a mesma comparação roda sobre o state:

```bash
tofu -chdir=infra/opentofu/env/prod output -json api_runtime_config > <privado>/config.json
python3 -I scripts/opentofu/prod_gates.py config <privado>/config.json <privado>/s57-config.json
```

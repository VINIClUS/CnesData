# Freeze de custo (#477)

O que muda quando o freeze agregado de custo está ativo e como provar o efeito sem depender do
Budget real. Este runbook não faz deploy e não dispara o Budget.

## Envelope

- Produto CnesData até USD 8 por mês; teto operacional agregado de USD 15, incluindo KMS,
  evidência e WAF, com a Budget action levando ao freeze (EPIC #465, seção Custos).
- O Budget e a ação de freeze têm dono externo (`personal-infra-live`). O CnesData só recebe
  `shared_outputs.budget_freeze` (`budget_arn`, `action_arn`, `policy_arn`) em
  `infra/opentofu/env/prod/variables.tf`, validados por forma pelo gate de
  [infrastructure-plan.md](infrastructure-plan.md).
- A reconciliação real do Budget para USD 15 está pendente (EXT-5/BACKEND-FREEZE). A
  configuração integrada em personal-infra-live#1 não demonstra aplicação real.

## Efeito do freeze

O freeze anexa a policy `cnesdata-budget-freeze` às roles alvo. Com ela anexada:

- Custo novo para: as ações de custo das roles alvo ficam negadas pela policy, cujo conteúdo
  é do produtor externo.
- Continuam: entrega de audit ao objeto com Object Lock, leitura do serving e backup (PITR do
  control plane e versionamento dos buckets).

O promote do Jenkins não consulta o freeze antes do plano.

## Athena

O Athena do operador tem corte próprio, que não depende deste freeze. Disable manual e
reativação com o alarme de cutoff em `OK` estão em [athena-operator.md](athena-operator.md).

## Drill

O drill prova o efeito, não o Budget: com a policy de freeze anexada, a leitura do serving e
a entrega de audit continuam na mesma janela.

A leitura das policies anexadas é só leitura:

```bash
aws iam list-attached-role-policies --role-name "$ROLE" --output json
```

## Evidência

O artefato guarda os nomes das policies anexadas e os booleanos de audit e leitura, sem ARN
nem conta.

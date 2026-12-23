# ADR 0003: API na VPS com Compose blue/green

Este registro explica por que a API roda num servidor próprio enquanto o resto é gerenciado pela
AWS, e como ela é trocada. Leia antes de mudar a implantação da API ou guardar estado em memória.

## Status e data

Aceita. Há duas datas:

- 2026-08-29: API na VPS (spec de implantação, seções 1 e 7, entregue no
  [#128](https://github.com/VINIClUS/CnesData/pull/128)). A spec de operações do mesmo PR já
  descreve atualizar uma API candidata, inativa, e apontar o proxy para ela (seção 2.4), sem usar
  o nome "blue/green".
- 2026-12: o nome "blue/green" aparece no [#623](https://github.com/VINIClUS/CnesData/pull/623)
  e hoje em `docs/architecture.md`. A entrega pelo Jenkins foi decidida em 2026-12-14
  ([#691](https://github.com/VINIClUS/CnesData/issues/691)) e está em uso desde 2026-12-16.

## Contexto

Há uma API FastAPI leve no caminho do dashboard e dos agentes. O resto é gerenciado na AWS.

VPS é um servidor virtual alugado. Blue/green é manter duas cópias ("cores") da API: a nova sobe ao
lado da antiga, e o proxy (o intermediário que recebe as requisições) troca de uma para a outra.

## Decisão

Rodar a imagem `central_api` em Docker Compose na VPS. O arquivo Compose vai dentro do bundle
assinado da promoção (o pacote que descreve a release). A troca de cor é feita pelo host.

No diagrama, a troca de cor e a cor anterior mantida em caso de falha vêm de `docs/architecture.md`
e dos runbooks. A checagem de saúde e a troca do proxy vêm da spec de operações (seção 2.4) e não
foram conferidas no host, cujo código não está neste repositório.

```mermaid
sequenceDiagram
    participant P as promote (Jenkins)
    participant H as host da API
    P->>H: deploy com o bundle
    H->>H: sobe a cor nova e checa a saúde
    alt cor nova saudável
        H->>H: proxy troca para a cor nova
        P->>H: smoke (teste rápido) da API
    else deploy falha
        H-->>P: erro, a cor anterior continua
    end
    opt falha depois de um deploy concluído
        P->>H: rollback
    end
```

## Motivo (inferido, não registrado)

Não achamos texto que compare a VPS com ECS, Lambda ou Kubernetes. A inferência é de custo:

- A spec de implantação se define como de custo limitado ("cost-bounded").
- A seção 8 da spec de operações exclui load balancer e NAT Gateway.
- A seção 11 da spec de implantação registra que o NAT Gateway foi evitado pelo custo fixo. Isso
  vale para o processamento, não para a API.

A spec de plano de dados (seção 3) diz que Kubernetes não é dependência mínima. Isso não é uma
rejeição de Kubernetes para a API.

## Consequências

### Boas

- O contêiner é endurecido: sistema de arquivos somente leitura, `cap_drop: ALL`, usuário não
  root, limites de CPU, memória e processos, e healthcheck.
- A volta da API é um comando: `cmd_rollback_api`.
- Depois do deploy, `cmd_smoke_api` testa a API.
- Segundo a spec e a arquitetura, a credencial AWS vem de
  IAM Roles Anywhere, que troca um certificado X.509 por uma credencial curta. Não há chave fixa.

### Ruins

- A troca de cor e o proxy ficam na infra do host, fora deste repo. Aqui só dá para ver os verbos
  `deploy` e `rollback`, não ler nem testar a troca.
- `DeviceCodeStore` e `AccessTokenStore` vivem em memória. Uma ativação de agente em andamento
  precisa recomeçar depois da troca ([#623](https://github.com/VINIClUS/CnesData/pull/623)).
- É um só host, sem réplica em outra máquina.
- Voltar só a API não desfaz o `tofu apply`: o processor segue na release nova.
- `deploy/compose.production.yaml`, o Compose do desenho de agosto, ainda existe. O bundle atual
  usa `deploy/api/compose.yaml`.

## Fontes

- [Spec de implantação em produção][deploy], seções 1, 7 e 11.
- [Spec de operações de produção][ops], seções 2.4 e 8.
- [Spec de plano de dados e orquestração][plano], seção 3.
- [Arquitetura, alvo de implantação](../architecture.md#deploy-target).
- [Runbook de release](../runbooks/release.md) e [de rollback](../runbooks/rollback.md).
- [Compose da API](../../deploy/api/compose.yaml) e [script de promoção][promote].
- [Device codes][device] e [access tokens][tokens].

[plano]: ../superpowers/specs/2026-08-16-parquet-data-plane-orchestration-design.md
[deploy]: ../superpowers/specs/2026-08-29-cnesdata-production-deployment-design.md
[ops]: ../superpowers/specs/2026-08-29-cnesdata-production-operations-design.md
[promote]: ../../deploy/ci/promote.sh
[device]: ../../packages/cnes_infra/src/cnes_infra/auth/device_codes.py
[tokens]: ../../packages/cnes_infra/src/cnes_infra/auth/access_tokens.py

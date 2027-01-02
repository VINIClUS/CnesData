# Registros de decisão de arquitetura

Este diretório guarda os ADRs do CnesData. Leia quando quiser saber por que algo é como é, ou
antes de propor uma mudança difícil de desfazer.

## O que é um ADR

ADR (Architecture Decision Record) é um registro curto de uma decisão, do motivo e do preço que
ela cobra. Um ADR não substitui a spec (o desenho detalhado) nem a
[arquitetura](../architecture.md).

Os oito primeiros foram escritos em 2026-12-23, depois das decisões, a partir de specs, issues,
PRs e código. A seção "Motivo" traz o que ficou registrado na época. Quando nada foi registrado,
o título é "Motivo (inferido, não registrado)" e o texto diz de que evidência saiu a inferência.

## Quando escrever

Escreva quando a decisão for difícil de desfazer, cruzar mais de um app ou deixar a pergunta
"por que assim?" para quem chegar depois. Não escreva para correção de bug, escolha local de
implementação ou algo que se reverte em um PR pequeno.

## Como criar

1. Use o próximo número de 4 dígitos e um nome em kebab-case (palavras separadas por hífen).
2. Comece com o título e um parágrafo "o que é e quando ler".
3. Copie as seções: Status e data; Contexto; Decisão; Motivo (ou "Motivo (inferido, não
   registrado)"); Consequências, com "Boas" e "Ruins"; Fontes.
4. Adicione a linha no índice abaixo.
5. Rode `python scripts/check_no_infra_coupling.py`.
6. Abra o PR contra `develop`, com commit `docs(adr): ...`.

Status possíveis: Proposta, Aceita ou Substituída por ADR N. Quando a decisão muda, não
reescreva o ADR aceito: crie outro e marque o antigo como substituído. Correção de fato errado
pode ser feita no próprio arquivo.

## Índice

| ADR | Decisão | Status | Data da decisão | Motivo |
|---|---|---|---|---|
| [0001](0001-dynamodb-control-plane.md) | DynamoDB como control plane | Aceita | 2026-08-16 | inferido |
| [0002](0002-step-functions-orquestrador.md) | Step Functions como orquestrador | Aceita | 2026-08-16; restrita em 2026-08-29; emendada em 2026-10-31 | inferido |
| [0003](0003-api-vps-blue-green.md) | API na VPS com Compose blue/green | Aceita | 2026-08-29 (VPS); 2026-12 (nome blue/green) | inferido |
| [0004](0004-fim-do-perfil-local.md) | Fim do perfil local | Aceita | 2026-12-10 | inferido |
| [0005](0005-transactional-outbox.md) | Transactional outbox | Aceita | 2026-08-16 | registrado |
| [0006](0006-monolito-modular-monorepo.md) | Monorepo com núcleo modular compartilhado | Aceita | 2026-04-13 (monorepo); 2026-12-19 (fronteiras) | inferido |
| [0007](0007-jenkins-na-entrega.md) | Jenkins na entrega, CI no GitHub Actions | Aceita | 2026-12-14 | inferido |
| [0008](0008-tenant-so-pela-credencial.md) | Tenant só pela credencial | Aceita | 2026-08-16 | registrado |
| [0009](0009-componentes-e-fachadas.md) | Componentes sem ciclo, com fachada | Aceita | 2026-12-24 | registrado |
| [0010](0010-dado-pessoal-so-por-rota-autenticada.md) | Dado pessoal só por rota autenticada | Aceita | 2027-01-02 | registrado em parte |

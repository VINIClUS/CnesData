# ADR 0009: Componentes sem ciclo, com fachada

Este registro diz como dividir o código Python em componentes e quem pode importar o quê dentro de
um pacote. Leia antes de criar um subpacote, mover um módulo ou criar um `Protocol`.

## Status e data

Aceita em 2026-12-24. Em vigor em todos os componentes, com as exceções listadas no
[mapa de componentes](../architecture/components.md#exceções-à-fachada).

## Contexto

O [ADR 0006](0006-monolito-modular-monorepo.md) trava as camadas entre pacotes, não o que acontece
dentro de cada um. Em `develop@b5093f029` havia 11 arestas de ciclo na baseline, módulos soltos na
raiz de `cnes_domain`, e código de fora importando módulos internos de outro componente.

A distância da sequência principal (D) média era 0,53. Entre os 21 componentes com Ca maior ou
igual a Ce, sem contar a composição dos apps, era 0,71.

## Decisão

1. **Código só em componente folha.** Pacote com subpacotes fica com `__init__` vazio ou só com a
   fachada. Exceção: entrypoints e composição de `central_api`, `data_processor` e `billing_worker`.
2. **Componente é um assunto.** O que muda junto fica junto. O que é gravado na mesma transação do
   DynamoDB pode cruzar componentes, mas em um sentido só.
3. **Zero ciclos.** O gate `checks.d/33` conta import tardio, mas não import só de tipo. Os de tipo
   ficam a cargo dos contratos do `.importlinter`, que os enxerga.
4. **Quem é de fora importa a fachada**, o `__init__` do componente. O import-linter garante.
   A fachada exporta só o que tem uso externo.
5. **`Protocol` só onde há variação real**: um adapter que se troca ou se simula em teste.
6. **D orienta, não reprova.** 0,71 é a referência para componentes estáveis. Acima dela, ou o
   componente é dividido por coesão, ou o motivo fica em
   [components.md](../architecture/components.md#componentes-com-d-acima-de-071).

## Motivo

O dono pediu essas regras em 2026-12-24. D não vira gate porque o jeito fácil de melhorar o
número é criar interface sem uso, o que piora o código. O gate de D já existiu e foi retirado em
2026-12-21.

## Consequências

### Boas

- Mudar um módulo interno não exige procurar quem o importa fora do componente.
- Ciclo novo e atalho por fora da fachada reprovam no PR.

### Ruins

- O domínio continua com D alto: entidades e enums são estáveis e concretos por natureza.
- Mover módulo muda caminho em baselines, workflows e testes.
- Cinco módulos ficam fora da regra da fachada, porque um consumidor externo os executa isolados:
  ver `tests/quality/test_product_frames_isolados.py`.

## Fontes

- [Mapa de componentes](../architecture/components.md)
- [Tabela de acoplamento](../architecture/coupling-table.md) e
  [como lê-la](../architecture/coupling.md)
- [Regras do gate de ciclos](../quality/static-gates.md#fitness-de-arquitetura)

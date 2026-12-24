# ADR 0004: Fim do perfil local

Este registro explica a decisão de rodar o CnesData só sobre a AWS. Leia antes de propor uma
instalação sem nuvem, ou quando uma spec antiga falar em SQLite ou em `PROFILE=local`.

## Status e data

Aceita em 2026-12-10, com o merge dos PRs
[#663](https://github.com/VINIClUS/CnesData/pull/663),
[#664](https://github.com/VINIClUS/CnesData/pull/664) e
[#665](https://github.com/VINIClUS/CnesData/pull/665).

Substitui a parte `local` da
[spec do plano de dados](
../superpowers/specs/2026-08-16-parquet-data-plane-orchestration-design.md),
de 2026-08-16.

## Contexto

A spec previa dois perfis, ou seja, duas montagens do mesmo sistema:

- `local`: uma instalação por município, sem nuvem, com SQLite e arquivos em disco;
- `aws`: vários municípios sobre serviços gerenciados.

Os dois deviam obedecer aos mesmos contratos. Esses contratos são as portas: interfaces que o
domínio usa sem saber qual tecnologia está por trás. O
[EPIC #97](https://github.com/VINIClUS/CnesData/issues/97) entregou o perfil local.

## Decisão

Só existe `PROFILE=aws`. Se a variável faltar ou tiver outro valor, o processo falha na partida.

O desenvolvimento passa a ser feito por testes, com moto (simulador da AWS em Python) e
emuladores.

## Motivo (inferido, não registrado)

O [PR #665](https://github.com/VINIClUS/CnesData/pull/665) lista o que sai e registra como
consequência aceita a perda do ambiente local completo. Ele não diz por que o perfil saiu.

A inferência vem do que foi removido: adapters SQLite, armazenamento de objetos em disco, login
local e o pool local de execução. Era uma segunda implementação de várias portas, enquanto a
produção é AWS. Provavelmente se quis parar de manter dois conjuntos de adapters, mas nenhum
texto afirma isso. Não achamos comparação registrada entre manter e retirar o perfil.

## Consequências

### Boas

- `RuntimeProfile`, em [profiles.py](../../packages/cnes_domain/src/cnes_domain/runtime/profiles.py),
  tem um único valor.
- A API recusa subir sem o perfil: `lifespan`, em
  [deps.py](../../apps/central_api/src/central_api/deps.py), levanta `code=profile_required`.
- O worker faz o mesmo: `main`, em
  [main.py](../../apps/data_processor/src/data_processor/main.py), registra `profile_required` e
  sai com código 1.
- Segundo o código, há um só backend por porta de persistência e execução: DynamoDB, S3 e Step
  Functions.
- Testes que usavam SQLite e disco passaram a usar, via moto, os adapters (implementações das
  portas) de DynamoDB e S3 ([PR #664](https://github.com/VINIClUS/CnesData/pull/664)).

### Ruins

- Não há como subir a plataforma inteira na própria máquina, como diz
  [development.md](../development.md).
- Os emuladores (moto, DynamoDB Local, LocalStack e Floci, os três últimos em
  [docker-compose.yml](../../docker-compose.yml)) não provam o comportamento real da AWS. A
  [spec de adapters](
  ../superpowers/specs/2026-08-28-cnesdata-phase2-readiness-and-adapter-hardening-design.md)
  já avisava, por exemplo, que eles não comprovam a retenção imutável do S3 (Object Lock).
- O desenho deixa de cobrir o município que não pode usar nuvem.
- As specs e os planos de agosto ainda descrevem o perfil local. Leia-os como história.
- Sobrou texto antigo em [project-context.md](../project-context.md), que ainda cita
  "in-process loop (local)".

As portas continuam em [cnes_domain/ports](../../packages/cnes_domain/src/cnes_domain/ports/).
Elas não dependem de quantos perfis existem.

## Fontes

- [Spec do plano de dados](
  ../superpowers/specs/2026-08-16-parquet-data-plane-orchestration-design.md):
  "Decisões centrais" e "Ports e adapters"
- [Spec de adapters](
  ../superpowers/specs/2026-08-28-cnesdata-phase2-readiness-and-adapter-hardening-design.md):
  política de emuladores
- [EPIC #97](https://github.com/VINIClUS/CnesData/issues/97)
- PRs [#663](https://github.com/VINIClUS/CnesData/pull/663),
  [#664](https://github.com/VINIClUS/CnesData/pull/664) e
  [#665](https://github.com/VINIClUS/CnesData/pull/665)

---
name: codemod
description: Use para uma mudança mecânica repetida em muitos arquivos Python (retipar anotações, trocar chamada, achar um padrão sintático) com LibCST ou ast-grep.
---

# Codemod

## Achar (ast-grep)

- Padrão avulso: `uv run ast-grep run --lang python --pattern 'datetime.now($$$A)' packages apps`
- Regras do repo (`sgconfig.yml`): `uv run ast-grep scan packages apps`
- Testes das regras: `uv run ast-grep test`
- Reescrita simples (só mostra o diff; `-U` aplica). Os argumentos só passam para a reescrita
  com metavariável nomeada (`$$$A`, não `$$$`):
  `uv run ast-grep run --lang python --pattern 'datetime.now($$$A)' --rewrite 'clock($$$A)' packages apps`

Regra permanente vai em `quality/ast-grep/rules/` e passa pelo ratchet (`quality-gates`).

## Reescrever (LibCST)

Use quando depender de nome de símbolo ou precisar adicionar import.
Exemplo pronto: `scripts/codemods/newtype_annotations.py`.

```bash
uv run python -m scripts.codemods.newtype_annotations --check packages/cnes_domain/src
uv run python -m scripts.codemods.newtype_annotations \
  --map tenant_id=TenantId --module cnes_domain.kernel.types packages/cnes_domain/src
```

- `--check` não escreve e sai com 1 se há arquivo pendente. Rode sempre como `-m`.
- `--wrap-literals` e `--pyright-json <relatorio>` só agem em caminhos com `tests`.
- `packages/cnes_contracts` é pulado.

Codemod novo: `scripts/codemods/<nome>.py` com `VisitorBasedCodemodCommand` e um `--check`,
teste antes em `tests/quality/` (entrada e saída de `transform_source`), idempotente.

## Depois de aplicar

`git diff`, `uv run ruff check --fix <arquivos>`, `uv run ruff format <arquivos>`,
`uv run pyright` e os testes dos pacotes tocados.

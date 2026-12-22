# quality-kit

O ratchet de qualidade do CnesData para copiar a outro repositório: `ratchet.py`, `lib.sh` e
`run_checks.sh`, o layout `checks.d/`/`nightly.d/` e um check de exemplo com selftest. As regras
do ratchet (chaves, modos, regressão, stale) estão em `docs/quality.md` do CnesData.

Requisitos no destino: raiz de um repo git, `bash`, GNU `timeout`, `uv` e um Python que o `uv`
encontre. Não precisa de projeto uv; se o destino tiver um, o `uv run --no-build` usa o ambiente
dele.

## Instalar

```bash
bash quality-kit/install.sh /caminho/do/repo
cd /caminho/do/repo
RATCHET_MODE=init bash scripts/quality/checks.d/10-fixme.sh
bash scripts/quality/run_checks.sh scripts/quality/checks.d
```

Os três arquivos do núcleo saem do `HEAD` do CnesData (o SHA é impresso). O instalador não
sobrescreve: se algum destino já existe, recusa sem escrever nada. Versione o que ele criou e a
baseline em `quality/baselines/`.

## Adicionar um check

1. `scripts/quality/checks.d/NN-nome.sh` (rápido) ou `nightly.d/` (pesado), no molde do
   `10-fixme.sh`: gere uma chave `path::regra::símbolo` por ocorrência, sem número de linha.
2. `source "$(dirname "$0")/../lib.sh"` e `ratchet_run violations <nome> <arquivo-de-chaves>`.
3. `RATCHET_MODE=init bash <check>` e versione a baseline.
4. Prove os três casos: regressão semeada falha, baseline passa, baseline encolhível falha.

Para trocar o exemplo por um check próprio, ajuste também o `00-selftest.sh`, que o usa.

## Rodada 2

- `infra-ansible` e `infra-ansible-inventory`: já têm pytest e linters no CI, sem dívida para
  ratchet. Nada a instalar agora.
- `personal-infra-live`: Actions desligado por decisão do dono; só valeria a execução local.

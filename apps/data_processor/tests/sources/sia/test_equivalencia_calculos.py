"""Equivalência byte a byte dos cálculos SIA de serving e de município (#872)."""

from __future__ import annotations

import hashlib
import json
from io import BytesIO
from typing import TYPE_CHECKING

import polars as pl
import pytest
from inline_snapshot import snapshot

from cnes_contracts.manifests.outputs import OutputManifest
from cnes_contracts.manifests.processing import ReconcileResult
from data_processor.sources.sia.contract import SIA_LAYOUT
from data_processor.sources.sia.serving import materialize_sia
from data_processor.sources.sia.sia_dim_sync import build_reference_municipio

from .conftest import NOW

if TYPE_CHECKING:
    from .conftest import SiaHarness

_RECONCILED = {
    "cnes": pl.String,
    "fonte": pl.String,
    "linhas": pl.Int64,
    "quantidade": pl.Int64,
    "valor_aprovado_cents": pl.Int64,
}
_DIVERGENCES = {"cnes": pl.String, "tipo": pl.String}
_PREFIX = "reconciliation/354130/2026-01/run-sia-1"

_VARIOS_CNES = (
    [
        ("9000000", "SIA_BPI", 1, 7, None),
        ("0000001", "SIA_APA", 2, 3, 100),
        ("5000000", "SIA_BPIHST", 4, None, 999),
        ("9000000", "SIA_APA", 3, -5, None),
        ("0000001", "SIA_APA", 5, 2**40, -40),
        ("5000000", "SIA_OUTRA", 8, 8, 8),
        ("7000000", None, 1, 1, 1),
        ("0000001", "SIA_BPI", 1, 2, 555),
    ],
    [
        ("9000000", "procedimento_desconhecido"),
        (None, "referencia_sigtap_vazia"),
        ("0000001", "candidato_duplicado_bpi_bpihst"),
        ("3333333", "procedimento_desconhecido"),
        ("0000001", "candidato_duplicado_bpi_bpihst"),
        ("0000001", "tipo_desconhecido"),
        ("5000000", None),
    ],
)
_SEM_PRODUCAO = ([], [(None, "referencia_sigtap_vazia"), ("1", "procedimento_desconhecido")])
_SOMENTE_CNES_NULO = (
    [(None, "SIA_APA", 1, 2, 3), (None, "SIA_BPI", 4, 5, None)],
    [(None, "procedimento_desconhecido")],
)
_DOCUMENTO_VARIOS_CNES = snapshot("""\
{
  "schema_version": "sia-by-establishment-v1",
  "tenant_id": "354130",
  "run_id": "run-sia-1",
  "generated_at": "2026-02-01T04:00:00Z",
  "dataset": "sia",
  "competencia": "2026-01",
  "estabelecimentos": [
    {
      "cnes": "0000001",
      "totais_por_fonte": {
        "SIA_APA": {
          "linhas": 7,
          "quantidade": 1099511627779,
          "valor_aprovado_cents": 60
        },
        "SIA_BPI": {
          "linhas": 1,
          "quantidade": 2,
          "valor_aprovado_cents": null
        },
        "SIA_BPIHST": {
          "linhas": 0,
          "quantidade": 0,
          "valor_aprovado_cents": null
        }
      },
      "divergencias": {
        "candidato_duplicado_bpi_bpihst": 2,
        "referencia_sigtap_vazia": 0,
        "procedimento_desconhecido": 0
      }
    },
    {
      "cnes": "5000000",
      "totais_por_fonte": {
        "SIA_APA": {
          "linhas": 0,
          "quantidade": 0,
          "valor_aprovado_cents": 0
        },
        "SIA_BPI": {
          "linhas": 0,
          "quantidade": 0,
          "valor_aprovado_cents": null
        },
        "SIA_BPIHST": {
          "linhas": 4,
          "quantidade": 0,
          "valor_aprovado_cents": null
        }
      },
      "divergencias": {
        "candidato_duplicado_bpi_bpihst": 0,
        "referencia_sigtap_vazia": 0,
        "procedimento_desconhecido": 0
      }
    },
    {
      "cnes": "7000000",
      "totais_por_fonte": {
        "SIA_APA": {
          "linhas": 0,
          "quantidade": 0,
          "valor_aprovado_cents": 0
        },
        "SIA_BPI": {
          "linhas": 0,
          "quantidade": 0,
          "valor_aprovado_cents": null
        },
        "SIA_BPIHST": {
          "linhas": 0,
          "quantidade": 0,
          "valor_aprovado_cents": null
        }
      },
      "divergencias": {
        "candidato_duplicado_bpi_bpihst": 0,
        "referencia_sigtap_vazia": 0,
        "procedimento_desconhecido": 0
      }
    },
    {
      "cnes": "9000000",
      "totais_por_fonte": {
        "SIA_APA": {
          "linhas": 3,
          "quantidade": -5,
          "valor_aprovado_cents": 0
        },
        "SIA_BPI": {
          "linhas": 1,
          "quantidade": 7,
          "valor_aprovado_cents": null
        },
        "SIA_BPIHST": {
          "linhas": 0,
          "quantidade": 0,
          "valor_aprovado_cents": null
        }
      },
      "divergencias": {
        "candidato_duplicado_bpi_bpihst": 0,
        "referencia_sigtap_vazia": 0,
        "procedimento_desconhecido": 1
      }
    }
  ]
}
""")


def _manifest(sia: SiaHarness, key: str, frame: pl.DataFrame) -> OutputManifest:
    output = BytesIO()
    frame.write_parquet(output, metadata={"sia_kpis": json.dumps({"linhas_sia_apa": 1})})
    payload = output.getvalue()
    digest = hashlib.sha256(payload).hexdigest()
    sia.store.put(key, BytesIO(payload), digest)
    return OutputManifest(
        manifest_version=1,
        manifest_id=key,
        tenant_id="354130",
        layer="reconciliation",
        source_type=None,
        competencia="2026-01",
        run_id="run-sia-1",
        unit_id="unit-reconcile",
        attempt=1,
        schema_version="sia-reconciliation-v1",
        object_key=key,
        object_sha256=digest,
        row_count=frame.height,
        created_at=NOW,
    )


def _serving_bytes(sia: SiaHarness, rows: tuple[list, list]) -> dict[str, bytes]:
    reconciled = pl.DataFrame(rows[0], schema=_RECONCILED, orient="row")
    divergences = pl.DataFrame(rows[1], schema=_DIVERGENCES, orient="row")
    result = ReconcileResult(
        reconciliation_manifest=_manifest(
            sia, f"{_PREFIX}/{SIA_LAYOUT.reconciliation_filename}", reconciled
        ),
        divergence_manifest=_manifest(
            sia, f"{_PREFIX}/{SIA_LAYOUT.divergence_filename}", divergences
        ),
        kpis={},
    )
    materialized = materialize_sia(sia.materialize_request(result), sia.store)
    return {
        item.object_key.rsplit("/", 1)[-1]: sia.store.objects[item.object_key]
        for item in materialized.manifests
    }


def _digests(documents: dict[str, bytes]) -> dict[str, str]:
    return {name: hashlib.sha256(body).hexdigest()[:32] for name, body in documents.items()}


def test_serving_de_varios_cnes_fora_de_ordem_mantem_os_bytes(sia: SiaHarness) -> None:
    documents = _serving_bytes(sia, _VARIOS_CNES)

    assert documents["by-establishment.json"].decode() == _DOCUMENTO_VARIOS_CNES
    assert _digests(documents) == snapshot(
        {
            "by-establishment.json": "34292c0c1cd47f29b71943fb165c0e21",
            "overview.json": "d6af9524e403a7cda1e379541bfa244b",
        }
    )


def test_serving_sem_producao_mantem_os_bytes(sia: SiaHarness) -> None:
    documents = _serving_bytes(sia, _SEM_PRODUCAO)

    assert documents["by-establishment.json"].decode() == snapshot("""\
{
  "schema_version": "sia-by-establishment-v1",
  "tenant_id": "354130",
  "run_id": "run-sia-1",
  "generated_at": "2026-02-01T04:00:00Z",
  "dataset": "sia",
  "competencia": "2026-01",
  "estabelecimentos": []
}
""")
    assert _digests(documents) == snapshot(
        {
            "by-establishment.json": "8ea64ccbe9870172691dffeb0f5f3f88",
            "overview.json": "bae1d562207bf5296356863c02d8e5da",
        }
    )


def test_serving_com_somente_cnes_nulo_mantem_os_bytes(sia: SiaHarness) -> None:
    documents = _serving_bytes(sia, _SOMENTE_CNES_NULO)

    assert documents["by-establishment.json"].decode() == snapshot("""\
{
  "schema_version": "sia-by-establishment-v1",
  "tenant_id": "354130",
  "run_id": "run-sia-1",
  "generated_at": "2026-02-01T04:00:00Z",
  "dataset": "sia",
  "competencia": "2026-01",
  "estabelecimentos": [
    {
      "cnes": null,
      "totais_por_fonte": {
        "SIA_APA": {
          "linhas": 0,
          "quantidade": 0,
          "valor_aprovado_cents": 0
        },
        "SIA_BPI": {
          "linhas": 0,
          "quantidade": 0,
          "valor_aprovado_cents": null
        },
        "SIA_BPIHST": {
          "linhas": 0,
          "quantidade": 0,
          "valor_aprovado_cents": null
        }
      },
      "divergencias": {
        "candidato_duplicado_bpi_bpihst": 0,
        "referencia_sigtap_vazia": 0,
        "procedimento_desconhecido": 0
      }
    }
  ]
}
""")
    assert _digests(documents) == snapshot(
        {
            "by-establishment.json": "db66e62767bac97c6b361857ef78f129",
            "overview.json": "00d8489a7ab1329375929c80c72844f1",
        }
    )


def test_serving_com_cnes_nulo_e_preenchido_continua_falhando(sia: SiaHarness) -> None:
    rows = ([(None, "SIA_APA", 1, 1, 1), ("1", "SIA_APA", 1, 1, 1)], [])

    with pytest.raises(TypeError):
        _serving_bytes(sia, rows)


_CODIGOS = [
    ("35", "4130"),
    (" 35 ", " 4130 "),
    ("3X", "4130"),
    (None, "4130"),
    ("35", None),
    ("35", ""),
    ("35", "354130"),
    (None, "355030"),
    ("35", "3541307"),
    ("35", "3541300"),
    ("35", "35413"),
    ("35", "35413070"),
    ("35", "41A0"),
    ("35", "35413O"),
    ("35", "\u0663\u0665\u0664\u0661\u0663\u0660"),
    ("\u0663\u0665", "4130"),
    ("35", "999999"),
    ("35", "000000"),
]


def _municipios(codes: list[tuple[str | None, str | None]]) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "coduf": [uf for uf, _ in codes],
            "codmunic": [code for _, code in codes],
            "nome": [f"m{index}" for index in range(len(codes))],
            "_candidato": ["alheio"] * len(codes),
        },
        schema=dict.fromkeys(("coduf", "codmunic", "nome", "_candidato"), pl.String),
    )


def test_referencia_de_municipio_com_codigos_nulos_e_invalidos_mantem_a_saida() -> None:
    result = build_reference_municipio(_municipios(_CODIGOS))

    assert set(result.dtypes) == {pl.String}
    assert result.write_csv() == snapshot("""\
ibge6,ibge7,uf,nome,codmunic_origem
354130,3541307,35,m0,4130
354130,3541307,35,m1,4130
,,3X,m2,4130
,,,m3,4130
,,35,m4,
,,35,m5,
354130,3541307,35,m6,354130
355030,3550308,,m7,355030
354130,3541307,35,m8,3541307
,,35,m9,3541300
,,35,m10,35413
,,35,m11,35413070
,,35,m12,41A0
,,35,m13,35413O
,,35,m14,٣٥٤١٣٠
,,٣٥,m15,4130
999999,9999996,35,m16,999999
000000,0000000,35,m17,000000
""")


def test_referencia_de_municipio_sem_linhas_mantem_a_saida() -> None:
    result = build_reference_municipio(_municipios([]))

    assert set(result.dtypes) == {pl.String}
    assert result.write_csv() == snapshot("ibge6,ibge7,uf,nome,codmunic_origem\n")

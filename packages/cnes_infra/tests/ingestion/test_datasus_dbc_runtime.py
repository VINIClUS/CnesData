"""Testes de prontidão do runtime para arquivos DBC do DATASUS."""

from __future__ import annotations

from hashlib import sha256
from pathlib import Path
from re import search as regex_search
from re import split as regex_split
from re import subn as regex_subn
from sys import version_info
from tomllib import loads as load_toml
from typing import Any

import pytest
from dbfread import DBF

from cnes_contracts import RawManifest
from cnes_contracts.manifests.validation import manifest_sha256

_ROOT = Path(__file__).resolve().parents[4]
_FIXTURE = Path(__file__).parent / "fixtures" / "PFSP2601.dbc"
_PF_DICTIONARY = _ROOT / "docs" / "data-dictionary-datasus-pf.md"
_GOLDEN = _ROOT / "docs" / "fixtures" / "data-plane" / "raw-manifest-v1.json"
_PHASE3_PLAN = (
    _ROOT
    / "docs"
    / "superpowers"
    / "plans"
    / "2026-08-23-cnesdata-data-plane-local-profile-implementation-plan.md"
)
_PHASE3_SPEC = (
    _ROOT
    / "docs"
    / "superpowers"
    / "specs"
    / "2026-09-06-cnesdata-phase3-raw-ingestion-contract.md"
)
_GOLDEN_SHA256 = "9c6005f90bbc5af3bcb3c5469474e44ea895e4e2e8ef27e014e0933e45af0e99"
_GOLDEN_BYTES = (
    b'{"manifest_version":1,"manifest_id":"fixture-cnes-nacional-v1",'
    b'"tenant_id":"354130","source_type":"CNES_NACIONAL","file_subtype":"CNES_VINCULO",'
    b'"competencia":"2026-01","agent_id":"system-datasus","agent_version":"1.0.0",'
    b'"schema_version":"cnes-profissional-v1","snapshot_mode":"FULL",'
    b'"snapshot_id":"fixture-cnes-nacional-v1","base_snapshot_id":null,"sequence":1,'
    b'"previous_manifest_sha256":null,'
    b'"object_sha256":"30a60a84af9b06c568fe6170ce72365ee33cb1a706f130cc5bc7e197aef348ec",'
    b'"row_count":5,"size_bytes":5123,'
    b'"object_key":"raw/354130/CNES_NACIONAL/2026-01/fixture-cnes-nacional-v1/data.parquet",'
    b'"created_at":"2026-02-01T00:00:00Z"}'
)
_PF_LAYOUT = (
    ("CNES", "C", 7, 0),
    ("CODUFMUN", "C", 6, 0),
    ("REGSAUDE", "C", 4, 0),
    ("MICR_REG", "C", 6, 0),
    ("DISTRSAN", "C", 4, 0),
    ("DISTRADM", "C", 4, 0),
    ("TPGESTAO", "C", 1, 0),
    ("PF_PJ", "C", 1, 0),
    ("CPF_CNPJ", "C", 14, 0),
    ("NIV_DEP", "C", 1, 0),
    ("CNPJ_MAN", "C", 14, 0),
    ("ESFERA_A", "C", 2, 0),
    ("ATIVIDAD", "C", 2, 0),
    ("RETENCAO", "C", 2, 0),
    ("NATUREZA", "C", 2, 0),
    ("CLIENTEL", "C", 2, 0),
    ("TP_UNID", "C", 2, 0),
    ("TURNO_AT", "C", 2, 0),
    ("NIV_HIER", "C", 2, 0),
    ("TERCEIRO", "C", 1, 0),
    ("CPF_PROF", "C", 11, 0),
    ("CPFUNICO", "C", 1, 0),
    ("CBO", "C", 6, 0),
    ("CBOUNICO", "C", 6, 0),
    ("NOMEPROF", "C", 60, 0),
    ("CNS_PROF", "C", 15, 0),
    ("CONSELHO", "C", 2, 0),
    ("REGISTRO", "C", 13, 0),
    ("VINCULAC", "C", 6, 0),
    ("VINCUL_C", "C", 1, 0),
    ("VINCUL_A", "C", 1, 0),
    ("VINCUL_N", "C", 1, 0),
    ("PROF_SUS", "C", 1, 0),
    ("PROFNSUS", "C", 1, 0),
    ("HORAOUTR", "N", 3, 0),
    ("HORAHOSP", "N", 3, 0),
    ("HORA_AMB", "N", 3, 0),
    ("COMPETEN", "C", 6, 0),
    ("UFMUNRES", "C", 6, 0),
    ("NAT_JUR", "C", 4, 0),
)
_PF_RECORD = {
    "CNES": "9999999",
    "CODUFMUN": "354130",
    "REGSAUDE": "0000",
    "MICR_REG": "000000",
    "DISTRSAN": "0000",
    "DISTRADM": "0000",
    "TPGESTAO": "0",
    "PF_PJ": "0",
    "CPF_CNPJ": "00000000000000",
    "NIV_DEP": "0",
    "CNPJ_MAN": "00000000000000",
    "ESFERA_A": "00",
    "ATIVIDAD": "00",
    "RETENCAO": "00",
    "NATUREZA": "00",
    "CLIENTEL": "00",
    "TP_UNID": "00",
    "TURNO_AT": "00",
    "NIV_HIER": "00",
    "TERCEIRO": "0",
    "CPF_PROF": "00000000000",
    "CPFUNICO": "0",
    "CBO": "000000",
    "CBOUNICO": "000000",
    "NOMEPROF": "PROFISSIONAL TESTE",
    "CNS_PROF": "000000000000000",
    "CONSELHO": "00",
    "REGISTRO": "0000000000000",
    "VINCULAC": "000000",
    "VINCUL_C": "0",
    "VINCUL_A": "0",
    "VINCUL_N": "0",
    "PROF_SUS": "0",
    "PROFNSUS": "0",
    "HORAOUTR": 0,
    "HORAHOSP": 0,
    "HORA_AMB": 0,
    "COMPETEN": "202601",
    "UFMUNRES": "354130",
    "NAT_JUR": "0000",
}


def _project(path: str) -> dict[str, Any]:
    return load_toml((_ROOT / path).read_text(encoding="utf-8"))["project"]


_RUNTIME_STAGE_HEADERS = ["python:3.13-slim AS production"]
_RUNTIME_FROM_LINES = ["FROM python:3.13-slim AS production\n"]
_RUNTIME_BUILDER_COPIES = (
    (
        "copy",
        "--from=builder",
        "/usr/local/lib/python3.13/site-packages",
        "/usr/local/lib/python3.13/site-packages",
    ),
    ("copy", "--from=builder", "/usr/local/bin/uvicorn", "/usr/local/bin/uvicorn"),
)


def _dockerfile_without_digests() -> str:
    dockerfile = (_ROOT / "apps" / "central_api" / "Dockerfile").read_text(encoding="utf-8")
    text, pinned = regex_subn(r"(?m)^(FROM \S+)@sha256:[0-9a-f]{64}", r"\1", dockerfile)
    assert pinned == 1 + len(_RUNTIME_FROM_LINES)
    return text


def _assert_runtime_isolated(runtime: str) -> None:
    assert "apt-get install" not in runtime
    assert regex_search(r"\b(?:cargo|rustc|gcc)\b", runtime) is None
    logical_runtime = runtime.replace("\\\n", " ")
    instructions = tuple(tuple(line.split()) for line in logical_runtime.splitlines())
    builder_copies = tuple(
        (tokens[0].casefold(), tokens[1].casefold(), *tokens[2:])
        for tokens in instructions
        if len(tokens) >= 2
        and tokens[0].casefold() == "copy"
        and "--from=builder" in (token.casefold() for token in tokens[1:])
    )
    assert builder_copies == _RUNTIME_BUILDER_COPIES


def _assert_toolchain_isolated(dockerfile: str) -> None:
    builder, *runtimes = regex_split(r"(?m)^FROM ", dockerfile)[1:]

    assert builder.startswith("python:3.13-slim AS builder")
    assert all(regex_search(rf"\b{tool}\b", builder) for tool in ("cargo", "rustc", "gcc"))
    assert builder.index("apt-get install") < builder.index("uv pip install")
    assert [runtime.splitlines()[0] for runtime in runtimes] == _RUNTIME_STAGE_HEADERS
    for runtime in runtimes:
        _assert_runtime_isolated(runtime)


def _assert_toolchain_isolation_fails(dockerfile: str) -> None:
    try:
        _assert_toolchain_isolated(dockerfile)
    except AssertionError:
        return
    raise AssertionError


def test_runtime_python313_falha_sem_modulo_dbc():
    assert version_info >= (3, 13)

    from datasus_dbc import decompress

    assert callable(decompress)


def test_fixture_dbc_converte_para_dbf_sem_dados_sensiveis(tmp_path: Path):
    from datasus_dbc import decompress

    output = tmp_path / "PFSP2601.dbf"
    decompress(str(_FIXTURE), str(output))

    table = DBF(output, load=False, encoding="latin-1")
    records = iter(table)
    record = next(records)

    assert table.loaded is False
    assert (
        tuple((field.name, field.type, field.length, field.decimal_count) for field in table.fields)
        == _PF_LAYOUT
    )
    assert dict(record) == _PF_RECORD
    exhausted = object()
    assert next(records, exhausted) is exhausted


def test_extra_national_fixa_dependencias_compativeis():
    infra = _project("packages/cnes_infra/pyproject.toml")
    central_api = _project("apps/central_api/pyproject.toml")

    assert infra["optional-dependencies"]["national"] == [
        "datasus-dbc>=0.1.3,<0.2",
        "dbfread>=2.0.7,<3",
    ]
    assert "cnes-infra[national]" in central_api["dependencies"]
    assert "cnes-infra" not in central_api["dependencies"]


def test_instalacao_local_declara_toolchain_do_extra_national():
    readme = (_ROOT / "README.md").read_text(encoding="utf-8")

    assert "Rust (`cargo` e `rustc`)" in readme
    assert "compilador C (`gcc` no Linux)" in readme


def test_contrato_resync_define_estado_duravel_e_replay_rejeitado():
    spec = _PHASE3_SPEC.read_text(encoding="utf-8")
    plan = _PHASE3_PLAN.read_text(encoding="utf-8")

    assert "RawResyncState" in spec
    assert "rejected_manifest_sha256" in spec
    assert "FULL aceito remove o marcador" in spec
    assert "RawResyncState" in plan
    assert "rejected_manifest_sha256" in plan
    assert "AgentRawManifestChainQuery" in plan
    assert "RawManifestByIdQuery" in plan
    assert plan.count("query_raw_resync_state") >= 2
    assert plan.count("query_raw_manifest_by_id") >= 2
    assert "git add apps/central_api/src/central_api/services \\" in plan
    assert "packages/cnes_infra/src/cnes_infra/control_plane" in plan
    assert "packages/cnes_infra/src/cnes_infra/control_plane_store/dynamodb_adapter.py" in plan


def test_contrato_parquet_distingue_schema_full_e_delta():
    spec = _PHASE3_SPEC.read_text(encoding="utf-8")
    dictionary = _PF_DICTIONARY.read_text(encoding="utf-8")
    plan = _PHASE3_PLAN.read_text(encoding="utf-8")

    assert "FULL contém exatamente as 14 colunas" in spec
    assert "DELTA contém exatamente 15 colunas" in spec
    assert "`_op` como a 15ª e última coluna" in spec
    assert "`_op` não integra a projeção de negócio" in dictionary
    assert "buckets na ordem fixa `I`, `U`, `D`" in spec
    assert "TestDeltaParquetOrdenaBucketsAntesDeSerializar" in plan


def test_plano_exige_terminacao_mtls_antes_de_expor_rotas_raw():
    spec = _PHASE3_SPEC.read_text(encoding="utf-8")
    plan = _PHASE3_PLAN.read_text(encoding="utf-8")

    assert "edge-mtls-proxy" in plan
    assert "não publica a porta do Uvicorn no host" in plan
    assert "overwrites all `X-SSL-Client-*` headers" in plan
    assert "terminador mTLS confiável" in spec


def test_imagem_runtime_importa_dbc_sem_cargo():
    dockerfile = _dockerfile_without_digests()

    _assert_toolchain_isolated(dockerfile)


@pytest.mark.parametrize("header", _RUNTIME_FROM_LINES, ids=["production"])
@pytest.mark.parametrize(
    "instruction",
    [
        "    COPY --from=builder /usr/local/bin /usr/local/bin",
        "copy --from=builder /usr/local/bin /usr/local/bin",
        "RUN apt-get update && apt-get install -y gcc",
        "RUN cargo --version",
    ],
    ids=["copy-amplo-indentado", "copy-amplo-minusculo", "apt-get-install", "toolchain"],
)
def test_imagem_runtime_rejeita_copy_amplo_e_toolchain_em_cada_estagio(
    header: str, instruction: str
):
    dockerfile = _dockerfile_without_digests()

    assert dockerfile.count(header) == 1
    _assert_toolchain_isolation_fails(dockerfile.replace(header, f"{header}{instruction}\n", 1))


@pytest.mark.parametrize("header", _RUNTIME_FROM_LINES, ids=["production"])
def test_imagem_runtime_rejeita_base_com_toolchain_em_cada_estagio(header: str):
    dockerfile = _dockerfile_without_digests()

    assert dockerfile.count(header) == 1
    _assert_toolchain_isolation_fails(dockerfile.replace(header, header.replace("-slim", ""), 1))


def test_manifesto_raw_golden_preserva_bytes_canonicos():
    payload = _GOLDEN.read_bytes()
    manifest = RawManifest.model_validate_json(payload)

    assert payload == _GOLDEN_BYTES
    assert sha256(payload).hexdigest() == _GOLDEN_SHA256
    assert manifest.model_dump_json(exclude_none=False, by_alias=False).encode() == payload
    assert manifest_sha256(manifest) == _GOLDEN_SHA256

"""Consumidor da activation na S9: limite de 1 GiB, plano sem vínculo e modo histórico."""

from __future__ import annotations

import json

import pytest

from release import build_activation as build
from release.verify_activation import admit_ext2, canonical, prepare_payload
from tests.production.delivery import test_activation_manifest as manifest
from tests.production.delivery._activation_fixtures import plan_admission
from tests.production.delivery.test_activation_anchor import _artifact, _publish_proof, _receipt

activation = manifest.activation
github = manifest.github
NOW = manifest.NOW
OCI = ("production-oci-central_api", "production-oci-data_processor")


class Recorder:
    def __init__(self):
        self.maximum = None

    def read(self, path, *, raw=False, maximum=0):
        self.maximum = maximum
        return b"zip" if raw else {}


def _ids(case):
    return {item["name"]: item["id"] for item in case["proof"]["r1_artifacts"]}


def _zips(case):
    return {call for call in case["github"].calls if call.endswith("/zip")}


def _route(case, name):
    return case["github"].api.routes[f"actions/artifacts/{_ids(case)[name]}"]


def _read(case, calls, name, suffix=""):
    route = f"actions/artifacts/{_ids(case)[name]}{suffix}"
    return any(call.endswith(route) for call in calls)


def _historical(case):
    raw = manifest.prepare(case)
    case["request"]["inputs"] = None
    case["request"]["mode"] = "historical"
    return raw


def _admit(case, raw):
    return admit_ext2(
        raw,
        request=case["request"],
        github=case["github"],
        governance=case["governance"],
        now=NOW,
        historical=case["request"]["mode"] == "historical",
    )


def test_leitura_do_artefato_usa_o_limite_de_1_gib():
    api = Recorder()
    assert build.read_metadata(api, "actions/artifacts/1/zip", raw=True) == b"zip"
    assert api.maximum == 1024**3


def test_admissao_planejada_sem_vinculo_e_aceita(activation):
    _, ref = _artifact(activation, "planned")
    members = activation["github"].api.payloads[_artifact(activation, "planned")[0]["name"]]
    assert json.loads(members["index.json"])["admission_proof"]["plan_binding_sha256"] is None
    assert ref["artifact_digest"] == _artifact(activation, "planned")[0]["digest"]
    source = activation["proof"]["source_sha"]
    assert json.loads(manifest.prepare(activation))["source_sha"] == source


def test_admissao_planejada_com_vinculo_e_recusada(activation):
    proof = activation["proof"]
    plan_admission(activation["github"].api, proof, proof["plan_binding_sha256"])
    _publish_proof(activation)
    with pytest.raises(ValueError, match="admission_binding"):
        manifest.prepare(activation)


def test_admissao_aplicada_continua_exigindo_o_vinculo(activation):
    artifact, ref = _artifact(activation, "applied")
    members = activation["github"].api.payloads[artifact["name"]]
    index = json.loads(members["index.json"])
    index["admission_proof"]["plan_binding_sha256"] = None
    members["index.json"] = canonical(index)
    activation["github"].api.refresh(artifact["name"])
    ref["artifact_digest"] = artifact["digest"]
    _receipt(activation, index_artifact_digest=ref["artifact_digest"])
    with pytest.raises(ValueError, match="admission_binding"):
        manifest.prepare(activation)


def test_historico_nao_baixa_os_zips_oci_e_admite_o_mesmo_payload(activation):
    expected = manifest.admit(activation, manifest.prepare(activation))
    raw = _historical(activation)
    activation["github"].calls.clear()
    assert _admit(activation, raw) == expected
    zips = _zips(activation)
    assert not any(_read(activation, zips, name, "/zip") for name in OCI)
    assert _read(activation, zips, "production-dashboard", "/zip")
    assert all(_read(activation, activation["github"].calls, name) for name in OCI)


def test_activation_baixa_e_confere_os_zips_oci(activation):
    manifest.prepare(activation)
    assert all(_read(activation, _zips(activation), name, "/zip") for name in OCI)
    _route(activation, "production-oci-data_processor")["size_in_bytes"] = 264_921_676
    with pytest.raises(ValueError, match="artifact_digest"):
        manifest.prepare(activation)


def test_historico_aceita_oci_acima_de_192_mib_e_recusa_acima_de_1_gib(activation):
    raw = _historical(activation)
    route = _route(activation, "production-oci-data_processor")
    route["size_in_bytes"] = 264_921_676
    assert set(_admit(activation, raw)) == {"candidate_bytes", "phase_a_bytes", "activation_fields"}
    route["size_in_bytes"] = 1024**3 + 1
    with pytest.raises(ValueError, match="artifact_size"):
        _admit(activation, raw)


@pytest.mark.parametrize(
    ("field", "value", "reason"),
    [
        ("digest", "sha256:" + "0" * 64, "artifact_origin"),
        ("name", "production-oci-outro", "r1_name"),
        ("expired", True, "artifact_origin"),
        ("expires_at", "2026-11-01T00:00:00Z", "expiry"),
        ("workflow_run", {"id": 999, "head_sha": "0" * 40, "head_branch": "x"}, "artifact_origin"),
        ("size_in_bytes", 0, "artifact_size"),
    ],
)
def test_historico_recusa_metadados_oci_divergentes(activation, field, value, reason):
    raw = _historical(activation)
    _route(activation, "production-oci-central_api")[field] = value
    with pytest.raises(ValueError, match=reason):
        _admit(activation, raw)


def test_payload_identico_nos_modos_activation_e_historico(activation):
    options = {"github": activation["github"], "governance": activation["governance"], "now": NOW}
    activation_raw = prepare_payload(activation["request"], **options)
    assert prepare_payload(activation["request"], **options, historical=True) == activation_raw

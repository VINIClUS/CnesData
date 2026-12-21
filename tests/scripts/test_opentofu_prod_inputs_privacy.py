import json
from pathlib import Path

import pytest

from scripts.opentofu import check_prod_inputs_privacy as privacy

FAKE_KEY = "arn:aws:kms:us-east-2:424242424242:key/42424242-4242-4242-8242-424242424242"
PUBLIC_KEY = "arn:aws:kms:us-east-2:111122223333:key/00000000-0000-4000-8000-000000000002"


def _write(path: Path, values: object) -> Path:
    path.write_text(json.dumps(values), encoding="utf-8")
    return path


def test_identificador_e_segmento_com_digito_exceto_regiao_e_comentario(tmp_path: Path) -> None:
    private = _write(
        tmp_path / "prod.tfvars.json",
        {
            "//": ["comentário com R4 e 2026-12-14"],
            "kms": FAKE_KEY,
            "names": ["cnesdata-prod-static-web", "us-east-2", "unit:3"],
            "enabled": True,
        },
    )

    assert privacy.identifiers(private) == {
        "424242424242",
        "42424242-4242-4242-8242-424242424242",
    }


def test_tfvars_privado_sem_identificador_publico_passa(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    private = _write(tmp_path / "prod.tfvars.json", {"kms": FAKE_KEY})

    assert privacy.main([str(private)]) == 0
    assert "privacy result=pass leaks=0" in capsys.readouterr().out.splitlines()


def test_identificador_privado_em_arquivo_publico_falha_sem_imprimir_o_valor(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    private = _write(tmp_path / "prod.tfvars.json", {"kms": PUBLIC_KEY})

    code = privacy.main([str(private)])
    output = capsys.readouterr().out

    assert code == 1
    assert "privacy result=fail" in output
    assert any(
        line.startswith("leak path=infra/opentofu/env/prod/prod.tfvars.example.json sha256=")
        for line in output.splitlines()
    )
    assert "00000000-0000-4000-8000-000000000002" not in output


def test_irmaos_do_tfvars_privado_tambem_sao_verificados(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    private = _write(tmp_path / "prod.tfvars.json", {"kms": FAKE_KEY})
    _write(tmp_path / "deployer.tfvars.json", {"static_web": {"distribution_id": "EEXAMPLE000000"}})

    assert privacy.main([str(private)]) == 1
    assert any(
        "deployer/deployer.tfvars.example.json" in line
        for line in capsys.readouterr().out.splitlines()
    )


@pytest.mark.parametrize(
    ("arguments", "reason"),
    [
        ([], "usage"),
        (["{missing}"], "private_tfvars_missing"),
        (["{empty}"], "private_tfvars_without_identifiers"),
    ],
)
def test_chamada_invalida_e_recusada(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], arguments: list[str], reason: str
) -> None:
    empty = _write(tmp_path / "empty.tfvars.json", {"name": "cnesdata-prod"})
    paths = {"missing": str(tmp_path / "ausente.json"), "empty": str(empty)}

    assert privacy.main([argument.format(**paths) for argument in arguments]) == 2
    assert f"reason={reason}" in capsys.readouterr().err


def test_arquivos_publicos_verificados_existem() -> None:
    assert all((privacy.REPO_ROOT / name).is_file() for name in privacy.PUBLIC_FILES)
    assert {
        "tests/production/infra/_live_plan_digests.json",
        "tests/scripts/test_opentofu_prod_gates.py",
    } <= set(privacy.PUBLIC_FILES)


def test_identificador_privado_no_snapshot_do_plano_vivo_falha(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    snapshot = privacy.REPO_ROOT / "tests/production/infra/_live_plan_digests.json"
    digest = next(iter(json.loads(snapshot.read_text(encoding="utf-8")).values()))
    private = _write(tmp_path / "prod.tfvars.json", {"kms": FAKE_KEY, "digest": digest})

    assert privacy.main([str(private)]) == 1
    assert any(
        line.startswith("leak path=tests/production/infra/_live_plan_digests.json ")
        for line in capsys.readouterr().out.splitlines()
    )

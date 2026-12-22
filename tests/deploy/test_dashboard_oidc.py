"""Guarda da promoção: OIDC inlinado no dist igual aos outputs do Cognito de produção."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from deploy.dashboard.oidc import OidcMismatchError, check_oidc, compiled_oidc, main
from tests.deploy._static_fakes import (
    COGNITO_CLIENT_ID,
    COGNITO_DOMAIN,
    COGNITO_ISSUER,
    INDEX_JS,
    dist_tar,
    env_literal,
    oidc_files,
    release_files,
)

if TYPE_CHECKING:
    from pathlib import Path

ACCOUNT = "123456789012"
EXPECTED = {
    "VITE_OIDC_AUTHORITY": COGNITO_ISSUER,
    "VITE_OIDC_CLIENT_ID": COGNITO_CLIENT_ID,
    "VITE_OIDC_DOMAIN": COGNITO_DOMAIN,
}
ALL_NAMES = "VITE_OIDC_AUTHORITY,VITE_OIDC_CLIENT_ID,VITE_OIDC_DOMAIN"


def test_extrai_os_valores_inlinados_com_e_sem_minificacao() -> None:
    contents = {
        "assets/a.js": env_literal({"VITE_OIDC_CLIENT_ID": COGNITO_CLIENT_ID}),
        "assets/b.js": b'var e={VITE_OIDC_DOMAIN:"' + COGNITO_DOMAIN.encode() + b'"};',
        "assets/c.js": b"VITE_OIDC_DOMAIN: preprocess(emptyToUndefined, string()),",
        "index.html": b'{"VITE_OIDC_AUTHORITY": "fora_dos_js"}',
    }
    assert compiled_oidc(contents) == {
        "VITE_OIDC_CLIENT_ID": {COGNITO_CLIENT_ID},
        "VITE_OIDC_DOMAIN": {COGNITO_DOMAIN},
    }


def test_dist_com_os_outputs_do_cognito_passa() -> None:
    check_oidc(oidc_files(), EXPECTED)


@pytest.mark.parametrize(
    ("values", "names"),
    [
        ({"VITE_OIDC_CLIENT_ID": "9z8y7x6w5v4u3t2s1r0q9p8o7n"}, "VITE_OIDC_CLIENT_ID"),
        (
            {"VITE_OIDC_AUTHORITY": "", "VITE_OIDC_DOMAIN": ""},
            "VITE_OIDC_AUTHORITY,VITE_OIDC_DOMAIN",
        ),
    ],
    ids=["client-recriado", "vazios"],
)
def test_dist_divergente_dos_outputs_e_recusado(values: dict[str, str], names: str) -> None:
    with pytest.raises(OidcMismatchError, match=f"^dashboard_oidc=mismatch names={names}$"):
        check_oidc(oidc_files(**values), EXPECTED)


def test_dist_sem_oidc_compilado_e_recusado() -> None:
    contents = {**release_files(), INDEX_JS: env_literal({})}
    with pytest.raises(OidcMismatchError, match=f"names={ALL_NAMES}$"):
        check_oidc(contents, EXPECTED)


def test_nome_compilado_com_dois_valores_e_recusado() -> None:
    other = env_literal({"VITE_OIDC_DOMAIN": COGNITO_DOMAIN + "x"})
    with pytest.raises(OidcMismatchError, match=r"names=VITE_OIDC_DOMAIN$"):
        check_oidc(oidc_files() | {"assets/outro.js": other}, EXPECTED)


def test_output_vazio_do_tofu_falha_fechado() -> None:
    with pytest.raises(OidcMismatchError, match=r"names=VITE_OIDC_CLIENT_ID$"):
        check_oidc(oidc_files(VITE_OIDC_CLIENT_ID=""), EXPECTED | {"VITE_OIDC_CLIENT_ID": ""})


def _cli(tmp_path: Path, issuer: str) -> int:
    archive = tmp_path / "dist.tar"
    archive.write_bytes(dist_tar(oidc_files()))
    return main(
        [
            "--dist-tar",
            str(archive),
            "--issuer",
            issuer,
            "--client-id",
            COGNITO_CLIENT_ID,
            "--domain",
            COGNITO_DOMAIN,
        ]
    )


def test_cli_confere_o_dist_tar_e_imprime_so_os_nomes(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _cli(tmp_path, COGNITO_ISSUER) == 0
    assert capsys.readouterr().out == f"dashboard_oidc=ok names={ALL_NAMES}\n"


def test_cli_divergente_nao_mostra_valores_nem_account_id(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    issuer = f"arn:aws:cognito-idp:us-east-2:{ACCOUNT}:userpool/us-east-2_aBcD3fGh1"
    with pytest.raises(OidcMismatchError) as error:
        _cli(tmp_path, issuer)
    shown = str(error.value) + "".join(capsys.readouterr())
    assert shown == "dashboard_oidc=mismatch names=VITE_OIDC_AUTHORITY"
    assert ACCOUNT not in shown

"""Stages do Dockerfile do dashboard: dist de produção testado antes do export."""

from __future__ import annotations

import json
import re
from pathlib import Path

from tests.deploy._cognito_contract import COGNITO_MODULE, PROD_ROOT, cognito_divergences

ROOT = Path(__file__).resolve().parents[2]
DOCKERFILE = ROOT / "apps/web_dashboard/Dockerfile"
OIDC = ("VITE_OIDC_AUTHORITY", "VITE_OIDC_CLIENT_ID", "VITE_OIDC_REDIRECT_URI", "VITE_OIDC_DOMAIN")
_FROM = re.compile(r"FROM\s+(\S+)(?:\s+AS\s+(\S+))?", re.IGNORECASE)


def _stages() -> list[tuple[str, str | None, list[str]]]:
    stages: list[tuple[str, str | None, list[str]]] = []
    logical = DOCKERFILE.read_text(encoding="utf-8").replace("\\\n", " ")
    for line in logical.splitlines():
        text = line.strip()
        if not text or text.startswith("#"):
            continue
        found = _FROM.fullmatch(text)
        if found is not None:
            stages.append((found.group(1), found.group(2), []))
        elif stages:
            stages[-1][2].append(" ".join(text.split()))
    return stages


def _stage(name: str) -> tuple[str, list[str]]:
    base, _, body = next(stage for stage in _stages() if stage[1] == name)
    return base, body


def test_nginx_continua_o_ultimo_stage_e_alvo_padrao() -> None:
    base, name, _ = _stages()[-1]
    assert base.startswith("nginx:")
    assert name is None


def test_dist_sai_de_scratch_e_so_copia_do_stage_de_teste() -> None:
    base, body = _stage("dist")
    assert base == "scratch"
    assert body == ["COPY --from=dist-test /dist/ /"]


def _dist_build_env() -> dict[str, str]:
    _, body = _stage("dist-build")
    lines = [line for line in body if line.startswith("ENV ")]
    assert len(lines) == 1
    return dict(item.split("=", 1) for item in lines[0].split()[1:])


def test_dist_build_usa_so_os_vite_de_producao_e_sem_minificar() -> None:
    base, body = _stage("dist-build")
    env = _dist_build_env()
    assert base == "source"
    assert [line.split()[0] for line in body] == ["ENV", "RUN"]
    assert body[1] == (
        "RUN bun run codegen && BUN_JSC_forceRAMSize=402653184 MIMALLOC_PURGE_DELAY=0 "
        "bunx --no-install vite build --minify false"
    )
    assert set(env) == {"VITE_RUNTIME_POLICY", "VITE_API_BASE_URL", *OIDC}
    assert (env["VITE_RUNTIME_POLICY"], env["VITE_API_BASE_URL"]) == (
        "production",
        "https://api.cnesdata.com.br/api/v1",
    )
    _, source = _stage("source")
    assert not [line for line in source if "VITE_" in line]


def test_dist_build_fixa_o_oidc_do_cognito_de_producao() -> None:
    env = _dist_build_env()
    assert cognito_divergences({name: {env[name]} for name in OIDC if name in env}) == []


def test_stage_de_teste_copia_o_contrato_do_cognito_que_o_oraculo_le() -> None:
    _, body = _stage("dist-test")
    for path in (COGNITO_MODULE, PROD_ROOT):
        relative = path.relative_to(ROOT).as_posix()
        assert f"COPY {relative} {relative}" in body


def test_dist_build_nao_roda_tsc_nem_o_script_build() -> None:
    """tsc -b com o bun como node passa de 1 GiB, o teto do buildkitd do Jenkins."""
    _, body = _stage("dist-build")
    runs = [line for line in body if line.startswith("RUN ")]
    assert runs
    for line in runs:
        assert "tsc" not in line
        assert "bun run build" not in line
        assert "typecheck" not in line


def test_typecheck_segue_no_stage_builder_da_imagem() -> None:
    _, body = _stage("builder")
    assert "RUN bun run codegen && bun run build && bun run bundle:check" in body
    package = json.loads((DOCKERFILE.parent / "package.json").read_text(encoding="utf-8"))
    assert package["scripts"]["build"].startswith("tsc -b && ")


def test_stage_de_teste_roda_os_test_dist_sobre_o_dist_exportado() -> None:
    base, body = _stage("dist-test")
    assert re.fullmatch(r"mcr\.microsoft\.com/playwright:v[\d.]+-noble@sha256:[0-9a-f]{64}", base)
    assert "COPY --from=dist-build /app/dist /dist" in body
    assert body[-1] == (
        "RUN PRODUCTION_DIST=/dist uv run --no-sync pytest -q -p no:cacheprovider "
        "tests/deploy/test_dashboard_dist.py -k test_dist_"
    )
    copies = [line for line in body if line.startswith("COPY --from=ghcr.io/astral-sh/uv:")]
    assert len(copies) == 1
    assert "@sha256:" in copies[0]

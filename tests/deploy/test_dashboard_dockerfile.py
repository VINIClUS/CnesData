"""Stages do Dockerfile do dashboard: dist de produção testado antes do export."""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DOCKERFILE = ROOT / "apps/web_dashboard/Dockerfile"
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


def test_dist_build_usa_so_os_vite_de_producao_e_sem_minificar() -> None:
    base, body = _stage("dist-build")
    assert base == "source"
    assert body == [
        "ENV VITE_RUNTIME_POLICY=production "
        "VITE_API_BASE_URL=https://api.cnesdata.com.br/api/v1",
        "RUN bun run codegen && bun run build --minify false",
    ]
    _, source = _stage("source")
    assert not [line for line in source if "VITE_" in line]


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

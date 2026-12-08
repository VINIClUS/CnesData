"""Sonda closed-ready: o zip recém-listado com 404 é relido; o resto falha fechado."""

from __future__ import annotations

import io
import urllib.error
from typing import ClassVar

import pytest

from scripts.promotion.closed_ready_probe import HttpApi, Target, Transport


class Response:
    headers: ClassVar[dict[str, str]] = {}

    def __enter__(self) -> Response:
        return self

    def __exit__(self, *exc: object) -> bool:
        return False

    def read(self) -> bytes:
        return b"zip"


def _missing() -> urllib.error.HTTPError:
    return urllib.error.HTTPError("https://x", 404, "x", {}, io.BytesIO(b""))  # type: ignore[arg-type]


class Opener:
    steps: list[object]

    def __init__(self, misses: int) -> None:
        self.steps = [*(_missing() for _ in range(misses)), Response()]

    def open(self, request: object, timeout: float | None = None) -> object:
        step = self.steps.pop(0)
        if isinstance(step, BaseException):
            raise step
        return step


def _api(misses: int, slept: list[float]) -> HttpApi:
    transport = Transport(opener=Opener(misses), sleep=slept.append)
    target = Target(1, 1, "application / execute")
    return HttpApi("VINIClUS/CnesData", target, "synthetic", transport)


def test_sonda_repete_404_do_zip_recem_listado() -> None:
    slept: list[float] = []
    assert _api(1, slept).archive(7) == b"zip"
    assert slept == [2]


def test_sonda_desiste_do_404_do_zip_depois_do_horizonte() -> None:
    slept: list[float] = []
    with pytest.raises(ValueError, match="closed_ready_probe=api"):
        _api(6, slept).archive(7)
    assert slept == [2, 4, 8, 15, 30]


def test_listagem_com_404_continua_falhando_na_hora() -> None:
    slept: list[float] = []
    with pytest.raises(ValueError, match="closed_ready_probe=api"):
        _api(1, slept).jobs()
    assert slept == []

"""Sonda closed-ready: o zip recém-listado que responde 404 é relido; outras leituras seguem falhando fechado."""
import io
import urllib.error

import pytest

from scripts.promotion.closed_ready_probe import HttpApi, Target, Transport


class Response:
    headers: dict[str, str] = {}

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def read(self):
        return b"zip"


class Opener:
    def __init__(self, misses):
        self.steps = [urllib.error.HTTPError("https://x", 404, "x", {}, io.BytesIO(b"")) for _ in range(misses)] + [Response()]

    def open(self, request, timeout=None):
        step = self.steps.pop(0)
        if isinstance(step, BaseException):
            raise step
        return step


def _api(misses, slept):
    transport = Transport(opener=Opener(misses), sleep=slept.append)
    return HttpApi("VINIClUS/CnesData", Target(1, 1, "application / execute"), "synthetic", transport)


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

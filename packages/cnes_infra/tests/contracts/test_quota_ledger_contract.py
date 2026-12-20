"""Contrato do livro de cota sob moto: comportamento e wire DynamoDB idêntico ao golden."""

from __future__ import annotations

import json
import os
from dataclasses import FrozenInstanceError
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from packages.cnes_infra.tests.contracts.quota_ledger_contract import (
    QuotaLedgerCase,
    quota_ledger_cases,
)
from packages.cnes_infra.tests.contracts.quota_ledger_subject import QuotaSubject, open_subject

if TYPE_CHECKING:
    from collections.abc import Iterator

_CATALOG = quota_ledger_cases()
_GOLDEN = Path(__file__).with_name("quota_ledger_wire.json")
_UPDATE = "QUOTA_LEDGER_WIRE=update uv run pytest " + _GOLDEN.with_name(Path(__file__).name).name


@pytest.fixture
def subject() -> Iterator[QuotaSubject]:
    with open_subject() as opened:
        yield opened


def _golden() -> dict[str, dict[str, str]]:
    return json.loads(_GOLDEN.read_text(encoding="utf-8"))


def _record(name: str, digests: dict[str, str]) -> None:
    current = _golden() if _GOLDEN.exists() else {}
    current[name] = digests
    ordered = {key: current[key] for key in sorted(current)}
    _GOLDEN.write_text(json.dumps(ordered, indent=1) + "\n", encoding="utf-8")


def _dump(name: str, subject: QuotaSubject) -> None:
    target = os.environ.get("QUOTA_LEDGER_WIRE_DUMP")
    if target:
        log = "\n".join(["# writes", *subject.wire.writes, "# reads", *subject.wire.reads])
        Path(target, f"{name}.jsonl").write_text(log + "\n", encoding="utf-8")


@pytest.mark.parametrize("case", _CATALOG, ids=lambda case: case.name)
def test_livro_de_cota_conforme_ao_contrato(case: QuotaLedgerCase, subject: QuotaSubject) -> None:
    case.run(subject)


@pytest.mark.parametrize("case", _CATALOG, ids=lambda case: case.name)
def test_wire_dynamodb_identico_ao_golden(case: QuotaLedgerCase, subject: QuotaSubject) -> None:
    case.run(subject)
    digests = subject.wire.digests()
    _dump(case.name, subject)
    if os.environ.get("QUOTA_LEDGER_WIRE") == "update":
        _record(case.name, digests)
    assert _golden().get(case.name) == digests, f"wire_changed case={case.name} fix={_UPDATE}"


def test_golden_cobre_exatamente_o_catalogo() -> None:
    assert set(_golden()) == {case.name for case in _CATALOG}


def test_rejeita_sujeito_sem_as_entradas() -> None:
    case = _CATALOG[0]
    with pytest.raises(AssertionError, match=f"case={case.name}"):
        case.run(object())  # type: ignore[arg-type]


def test_catalogo_e_estavel_e_congelado() -> None:
    assert quota_ledger_cases() == _CATALOG
    assert len({case.name for case in _CATALOG}) == len(_CATALOG)
    with pytest.raises(FrozenInstanceError):
        _CATALOG[0].name = "alterado"  # type: ignore[misc]

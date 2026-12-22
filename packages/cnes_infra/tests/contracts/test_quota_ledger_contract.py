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
from packages.cnes_infra.tests.contracts.quota_ledger_mutants import MUTANTS, apply_mutant
from packages.cnes_infra.tests.contracts.quota_ledger_mutants_wire import drop, on_transaction
from packages.cnes_infra.tests.contracts.quota_ledger_subject import QuotaSubject, open_subject

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    type Apply = Callable[[QuotaSubject, pytest.MonkeyPatch], None]

_CATALOG = quota_ledger_cases()
_GOLDEN = Path(__file__).with_name("quota_ledger_wire.json")
_UPDATE = "QUOTA_LEDGER_WIRE=update uv run pytest packages/cnes_infra/tests/contracts/" + (
    Path(__file__).name
)
_SAMPLE = os.environ.get("QUOTA_LEDGER_MUTANT_SAMPLE", "2")
_SNAPSHOT_GUARDS = frozenset(
    {
        "versao_do_snapshot_alterada_recusa_a_reserva",
        "agente_edge_recusa_snapshot_alterado",
        "tenant_faturado_recusa_snapshot_alterado_na_transacao",
    }
)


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


def _rivals(case: QuotaLedgerCase) -> tuple[QuotaLedgerCase, ...]:
    if _SAMPLE == "all":
        return _CATALOG
    index = _CATALOG.index(case)
    picked = (index + step for step in range(int(_SAMPLE) + 1))
    return tuple(_CATALOG[item % len(_CATALOG)] for item in picked)


def _killed_by(mutant: str, cases: tuple[QuotaLedgerCase, ...]) -> set[str]:
    return _killed(lambda subject, patch: apply_mutant(mutant, subject, patch), cases)


def _killed(apply: Apply, cases: tuple[QuotaLedgerCase, ...]) -> set[str]:
    killed: set[str] = set()
    for case in cases:
        with open_subject() as subject, pytest.MonkeyPatch.context() as patch:
            apply(subject, patch)
            try:
                case.run(subject)
            except AssertionError:
                killed.add(case.name)
    return killed


@pytest.mark.parametrize("case", _CATALOG, ids=lambda case: case.name)
def test_mutante_do_caso_so_e_morto_por_ele(case: QuotaLedgerCase) -> None:
    assert _killed_by(case.name, _rivals(case)) == {case.name}


def test_mutante_largo_e_morto_por_mais_de_um_caso_e_reprova_a_exclusividade() -> None:
    entitlement = "ConditionCheck:ENTITLEMENT"
    broad = on_transaction(frozenset({entitlement}), frozenset(), drop(entitlement))
    guards = tuple(case for case in _CATALOG if case.name in _SNAPSHOT_GUARDS)
    killed = _killed(broad, guards)
    assert killed == _SNAPSHOT_GUARDS
    assert killed != {guards[0].name}


def test_todo_caso_tem_um_mutante() -> None:
    assert set(MUTANTS) == {case.name for case in _CATALOG}


def test_amostra_de_rivais_e_deterministica_e_inclui_o_proprio_caso() -> None:
    first, last = _CATALOG[0], _CATALOG[-1]
    assert _rivals(first)[0] == first
    wrapped = _CATALOG if _SAMPLE == "all" else (last, *_CATALOG[: int(_SAMPLE)])
    assert _rivals(last) == wrapped
    assert len(_rivals(first)) == (len(_CATALOG) if _SAMPLE == "all" else int(_SAMPLE) + 1)

"""Catálogo do contrato do livro de cota: cenários estáveis sobre as entradas reais."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field

import pytest

from packages.cnes_infra.tests.contracts.quota_ledger_cases_edges import EDGE_RUNNERS
from packages.cnes_infra.tests.contracts.quota_ledger_cases_flows import FLOW_RUNNERS
from packages.cnes_infra.tests.contracts.quota_ledger_cases_guards import GUARD_RUNNERS
from packages.cnes_infra.tests.contracts.quota_ledger_cases_reserve import RESERVE_RUNNERS
from packages.cnes_infra.tests.contracts.quota_ledger_subject import QuotaSubject

type _Runner = Callable[[QuotaSubject], None]


@dataclass(frozen=True, slots=True)
class QuotaLedgerCase:
    """Executa um cenário do livro de cota contra o sujeito sob moto."""

    name: str
    _runner: _Runner = field(repr=False, compare=False)

    def run(self, subject: QuotaSubject) -> None:
        """Executa o caso e identifica qualquer falha pelo nome."""
        assert isinstance(subject, QuotaSubject), f"case={self.name}"
        try:
            self._runner(subject)
        except (Exception, pytest.fail.Exception) as error:
            raise AssertionError(f"case={self.name}") from error


def quota_ledger_cases() -> tuple[QuotaLedgerCase, ...]:
    """Returns: Catálogo estável. reserve = run, analítica e capacidade; consume e release =
    transições avulsas; settle = transição composta na transação do chamador (publicação,
    negação, agente Edge, tenant faturado); reconcile_expired = reservas vencidas; companion
    do Run e contagem de capacidade são ações de domínio do ledger; guardas = snapshot na
    transação, acesso de commit e idempotência; bordas = claim negado, espelho do dispatch,
    prova de tenant e leitura forte da capacidade.
    """
    runners = (*RESERVE_RUNNERS, *FLOW_RUNNERS, *GUARD_RUNNERS, *EDGE_RUNNERS)
    return tuple(
        QuotaLedgerCase(runner.__name__.removeprefix("_case_"), runner) for runner in runners
    )

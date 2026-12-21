"""Guarda do plano: recusa delete e replace, IAM só com permissão explícita."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import pytest

from deploy.plan_guard import PlanError, main, review

if TYPE_CHECKING:
    from pathlib import Path

TASK = "aws_ecs_task_definition"


def _change(kind: str, actions: list[str], name: str = "x") -> dict[str, Any]:
    return {
        "address": f"{kind}.{name}",
        "type": kind,
        "mode": "managed",
        "change": {"actions": actions},
    }


def _plan(*changes: dict[str, Any]) -> dict[str, Any]:
    return {"format_version": "1.2", "errored": False, "resource_changes": list(changes)}


def test_plano_so_com_replace_de_task_definition_e_updates_e_aceito() -> None:
    plan = _plan(
        _change(TASK, ["delete", "create"]),
        _change(TASK, ["create", "delete"], "y"),
        _change("aws_sfn_state_machine", ["update"]),
        _change("aws_s3_bucket", ["no-op"]),
        _change("aws_iam_policy_document", ["read"]),
    )
    result = review(plan, allow_iam=False)
    assert result.refused == ()
    assert result.counts == {"replace": 2, "update": 1, "no-op": 1, "read": 1}


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        (_change("aws_s3_bucket", ["delete"]), "delete"),
        (_change("aws_ecs_service", ["delete", "create"]), "replace"),
        (_change("aws_ecs_service", ["create", "delete"]), "replace"),
        (_change(TASK, ["delete"]), "delete"),
        (_change("aws_iam_role", ["create"]), "iam"),
        (_change("aws_iam_role_policy", ["delete"]), "delete"),
        (_change("aws_s3_bucket", ["forget"]), "action"),
        (_change("aws_s3_bucket", []), "action"),
    ],
)
def test_mudanca_fora_da_regra_e_recusada_com_endereco(change: dict[str, Any], reason: str) -> None:
    result = review(_plan(change), allow_iam=False)
    assert result.refused == ((change["address"], reason),)


def test_allow_iam_libera_so_create_de_iam() -> None:
    plan = _plan(
        _change("aws_iam_role", ["create"]),
        _change("aws_iam_role_policy", ["delete"], "old"),
        _change("aws_iam_role", ["delete", "create"], "swap"),
    )
    result = review(plan, allow_iam=True)
    assert result.refused == (
        ("aws_iam_role_policy.old", "delete"),
        ("aws_iam_role.swap", "replace"),
    )


@pytest.mark.parametrize(
    "plan",
    [
        {"format_version": "1.2", "errored": True},
        {"resource_changes": []},
        [],
        {"format_version": 1},
    ],
    ids=["errored", "sem-format-version", "lista", "format-version-numerico"],
)
def test_documento_que_nao_e_plano_valido_e_recusado(plan: Any) -> None:
    with pytest.raises(PlanError):
        review(plan, allow_iam=False)


def test_plano_sem_resource_changes_e_vazio() -> None:
    result = review({"format_version": "1.2"}, allow_iam=False)
    assert result.refused == ()
    assert result.counts == {}


def test_cli_imprime_resumo_e_falha_na_recusa(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "plan.json"
    path.write_text(json.dumps(_plan(_change(TASK, ["delete", "create"]))))
    monkeypatch.delenv("ALLOW_IAM_CHANGES", raising=False)
    assert main([str(path)]) == 0
    out = capsys.readouterr().out
    assert f"plan_change action=replace address={TASK}.x" in out
    assert "plan_guard=accepted replace=1" in out
    path.write_text(json.dumps(_plan(_change("aws_iam_role", ["create"]))))
    assert main([str(path)]) == 1
    assert "plan_guard=refused address=aws_iam_role.x reason=iam" in capsys.readouterr().out
    monkeypatch.setenv("ALLOW_IAM_CHANGES", "true")
    assert main([str(path)]) == 0
    monkeypatch.setenv("ALLOW_IAM_CHANGES", "TRUE")
    assert main([str(path)]) == 1

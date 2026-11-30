"""Índice planejado publicado como o IA: admissão de plano sem vínculo de plano salvo."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from release.verify_activation import canonical
from scripts.promotion._artifact_origin import artifact_content_hash

if TYPE_CHECKING:
    from collections.abc import Callable


def _rewrite(
    api: Any, ref: dict[str, Any], member: str, change: Callable[[Any], None]
) -> dict[str, bytes]:
    artifact = api.routes[f"actions/artifacts/{ref['artifact_id']}"]
    members = api.payloads[artifact["name"]]
    value = json.loads(members[member])
    change(value)
    members[member] = canonical(value)
    api.refresh(artifact["name"])
    ref["artifact_digest"] = artifact["digest"]
    return members


def plan_admission(api: Any, proof: dict[str, Any], binding: str | None = None) -> None:
    """Reescreve o vínculo da admissão planejada e religa applied, receipt e prova."""
    refs = proof["references"]
    planned = _rewrite(
        api,
        refs["planned"],
        "index.json",
        lambda index: index["admission_proof"].update(plan_binding_sha256=binding),
    )

    def relink(index: Any) -> None:
        for item in index["admission_proof"]["artifacts"]:
            if item["purpose"] == "planned":
                item["reference"]["artifact_digest"] = refs["planned"]["artifact_digest"]
                item["content_sha256"] = artifact_content_hash(planned)

    _rewrite(api, refs["applied"], "index.json", relink)
    _rewrite(
        api,
        refs["publication"],
        "receipt.json",
        lambda receipt: receipt.update(index_artifact_digest=refs["applied"]["artifact_digest"]),
    )

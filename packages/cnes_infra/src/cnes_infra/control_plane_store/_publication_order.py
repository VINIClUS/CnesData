"""Ordem entre a run que publica e a que o pointer já aponta."""

from datetime import datetime

from cnes_domain.control_plane import Conflict, DatasetVersion, Run
from cnes_domain.control_plane import ControlPlaneErrorCode as ErrorCode


def is_superseded(run: Run, active: DatasetVersion, active_run: Run | None) -> bool:
    """Compara pela maior tupla (competencia, created_at, run_id).

    Args: run: a que publica. active: versão do pointer. active_run: run dela, se existir.
    Returns: True quando o pointer deve continuar onde está.
    Raises: Conflict: POINTER_ORDER_UNKNOWN sem a run ativa e sem prova pela versão.
    """
    if active_run is not None:
        return _rank(run) < _rank(active_run)
    active_competencia = active.run_manifest_key.split("/")[2]
    if run.competencia != active_competencia:
        return run.competencia < active_competencia
    # A version is written after its run is created, so a later run is provably newer.
    if run.created_at > active.created_at:
        return False
    raise Conflict(ErrorCode.POINTER_ORDER_UNKNOWN)


def _rank(run: Run) -> tuple[str, datetime, str]:
    return run.competencia, run.created_at, run.run_id

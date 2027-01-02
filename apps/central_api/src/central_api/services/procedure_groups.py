"""Grupos da Tabela de Procedimentos do SUS, pelos dois primeiros dígitos do código SIGTAP."""

from __future__ import annotations

from typing import Final

# tb_grupo.txt of TabelaUnificada_202612_v2612301454.zip
# (ftp2.datasus.gov.br/pub/sistemas/tup/downloads), with the accent of "órgãos" corrected.
PROCEDURE_GROUPS: Final[dict[str, str]] = {
    "01": "Ações de promoção e prevenção em saúde",
    "02": "Procedimentos com finalidade diagnóstica",
    "03": "Procedimentos clínicos",
    "04": "Procedimentos cirúrgicos",
    "05": "Transplantes de órgãos, tecidos e células",
    "06": "Medicamentos",
    "07": "Órteses, próteses e materiais especiais",
    "08": "Ações complementares da atenção à saúde",
    "09": "Procedimentos para Ofertas de Cuidados Integrados",
}

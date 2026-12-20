"""Utilitários de competência — janela de coleta CNES Local."""

import re
from datetime import UTC, date, datetime, timedelta
from functools import lru_cache

import holidays
import icontract

_COMPETENCIA = re.compile(r"20[0-9]{2}-(0[1-9]|1[0-2])")
# The window of the last competência (2099-12) ends in January 2100.
_ANOS = range(2000, 2101)
# Filled up front: a lazy lookup fills the per-year cache, hidden state that makes the
# dia útil functions impure (CrossHair reports NotDeterministic).
_BR = holidays.country_holidays("BR", years=_ANOS)


def _no_dominio(ano: int, mes: int) -> bool:
    return ano in _ANOS and 1 <= mes <= 12


def _no_mes_pedido(ano: int, mes: int, result: date) -> bool:
    return (result.year, result.month) == (ano, mes)


def _dia_de_semana(result: date) -> bool:
    return result.weekday() < 5


def _fora_de_feriado(result: date) -> bool:
    return result not in _BR


def _depois_do_quinto(ano: int, mes: int, result: date) -> bool:
    return result > quinto_dia_util(ano, mes)


def _competencia_suportada(competencia: str) -> bool:
    return _COMPETENCIA.fullmatch(competencia) is not None


def _comeca_na_competencia(competencia: str, result: tuple[date, date]) -> bool:
    return f"{result[0]:%Y-%m}" == competencia


def _termina_no_mes_seguinte(result: tuple[date, date]) -> bool:
    inicio, fim = result
    return (fim.year - inicio.year) * 12 + fim.month - inicio.month == 1


@lru_cache(maxsize=256)
def _dia_util_n(ano: int, mes: int, n: int) -> date:
    dia = date(ano, mes, 1)
    count = 0
    while count < n:
        if dia.weekday() < 5 and dia not in _BR:
            count += 1
        if count < n:
            dia += timedelta(days=1)
    return dia


@icontract.require(_no_dominio)
@icontract.ensure(_no_mes_pedido)
@icontract.ensure(_dia_de_semana)
@icontract.ensure(_fora_de_feriado)
@lru_cache(maxsize=128)
def quinto_dia_util(ano: int, mes: int) -> date:
    """Retorna o 5º dia útil (seg–sex, sem feriados nacionais BR) do mês.

    Args:
        ano: Ano calendário.
        mes: Mês calendário 1–12.

    Returns:
        Data do 5º dia útil do mês.
    """
    return _dia_util_n(ano, mes, 5)


@icontract.require(_no_dominio)
@icontract.ensure(_depois_do_quinto)
@icontract.ensure(_no_mes_pedido)
@icontract.ensure(_dia_de_semana)
@icontract.ensure(_fora_de_feriado)
@lru_cache(maxsize=128)
def sexto_dia_util(ano: int, mes: int) -> date:
    """Retorna o 6º dia útil (seg–sex, sem feriados nacionais BR) do mês.

    Args:
        ano: Ano calendário.
        mes: Mês calendário 1–12.

    Returns:
        Data do 6º dia útil do mês.
    """
    return _dia_util_n(ano, mes, 6)


@icontract.require(_competencia_suportada)
@icontract.ensure(_comeca_na_competencia)
@icontract.ensure(_termina_no_mes_seguinte)
def janela_valida(competencia: str) -> tuple[date, date]:
    """Retorna (início_inclusivo, fim_exclusivo) da janela de coleta.

    Args:
        competencia: Competência no formato YYYY-MM.

    Returns:
        Tupla (inicio, fim): inicio inclusivo, fim exclusivo.
    """
    ano, mes = int(competencia[:4]), int(competencia[5:7])
    inicio = sexto_dia_util(ano, mes)
    ano_prox = ano if mes < 12 else ano + 1
    mes_prox = mes + 1 if mes < 12 else 1
    fim = sexto_dia_util(ano_prox, mes_prox)
    return inicio, fim


def periodo_atual() -> str:
    """Retorna competência corrente considerando a janela de coleta, no formato YYYY-MM."""
    hoje = datetime.now(tz=UTC).date()
    inicio_mes_atual = sexto_dia_util(hoje.year, hoje.month)
    if hoje >= inicio_mes_atual:
        return f"{hoje.year}-{hoje.month:02d}"
    mes_ant = hoje.month - 1 if hoje.month > 1 else 12
    ano_ant = hoje.year if hoje.month > 1 else hoje.year - 1
    return f"{ano_ant}-{mes_ant:02d}"

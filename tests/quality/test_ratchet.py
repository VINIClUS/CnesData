"""Contrato do ratchet: violações só encolhem e scores só sobem."""

from __future__ import annotations

import json
import logging
from typing import TYPE_CHECKING

import pytest

from scripts.quality.ratchet import (
    Finding,
    RatchetError,
    compare_scores,
    compare_violations,
    main,
    parse_scores,
    parse_violations,
)

if TYPE_CHECKING:
    from pathlib import Path

_KEY_A = "apps/x/src/a.py::C901::processar"
_KEY_B = "packages/y/src/b.py::ruff-format::file"


def _write(path: Path, text: str) -> Path:
    path.write_text(text, encoding="utf-8")
    return path


def _run(tmp_path: Path, mode: str, current: str, *extra: str) -> int:
    current_file = _write(tmp_path / "current.txt", current)
    return main(
        [
            mode,
            "--tool",
            "demo",
            "--kind",
            extra[0] if extra else "violations",
            "--current",
            str(current_file),
            "--baseline-dir",
            str(tmp_path / "baselines"),
            "--update-command",
            "RATCHET_MODE=update bash scripts/quality/checks.d/99-demo.sh",
            *extra[1:],
        ]
    )


def _baseline(tmp_path: Path) -> dict[str, object]:
    return json.loads((tmp_path / "baselines" / "demo.json").read_text(encoding="utf-8"))


def test_violacao_nova_falha_como_regressao() -> None:
    findings = compare_violations({_KEY_A: 1}, {_KEY_A: 1, _KEY_B: 1})

    assert findings == [Finding("regression", _KEY_B, 0, 1)]


def test_baseline_igual_ao_estado_atual_passa() -> None:
    assert compare_violations({_KEY_A: 2}, {_KEY_A: 2}) == []


def test_violacao_corrigida_sem_atualizar_baseline_falha_como_stale() -> None:
    findings = compare_violations({_KEY_A: 2, _KEY_B: 1}, {_KEY_A: 1})

    assert findings == [
        Finding("stale", _KEY_A, 2, 1),
        Finding("stale", _KEY_B, 1, 0),
    ]


def test_chave_repetida_conta_cada_ocorrencia() -> None:
    assert parse_violations(f"{_KEY_A}\n\n{_KEY_A}\n{_KEY_B}\n") == {_KEY_A: 2, _KEY_B: 1}


@pytest.mark.parametrize(
    "key",
    [
        "apps/a.py:12::C901::f",
        "apps/a.py::C901::12",
        "apps/a.py::C901::f:3:7",
    ],
)
def test_rejeita_chave_com_numero_de_linha(key: str) -> None:
    with pytest.raises(RatchetError, match="line_number_in_key"):
        parse_violations(key)


@pytest.mark.parametrize("key", ["apps/a.py::C901", "apps/a.py::::f", "a::b::c::d"])
def test_rejeita_chave_fora_do_formato_path_regra_simbolo(key: str) -> None:
    with pytest.raises(RatchetError, match="invalid_key"):
        parse_violations(key)


def test_score_abaixo_da_tolerancia_falha_como_regressao() -> None:
    findings = compare_scores({"cnes_domain.ids": 80.0}, {"cnes_domain.ids": 78.9}, 1.0)

    assert findings == [Finding("regression", "cnes_domain.ids", 80.0, 78.9)]


def test_score_dentro_da_tolerancia_passa() -> None:
    assert compare_scores({"m": 80.0}, {"m": 79.5}, 1.0) == []


def test_score_acima_da_tolerancia_so_avisa(caplog: pytest.LogCaptureFixture) -> None:
    assert compare_scores({"m": 80.0}, {"m": 90.0}, 1.0) == []
    assert "ratchet_score_up key=m baseline=80 current=90" in caplog.text


def test_modulo_sem_score_registrado_ou_removido_falha_como_stale() -> None:
    findings = compare_scores({"velho": 70.0}, {"novo": 60.0}, 0.0)

    assert findings == [Finding("stale", "novo", 0, 60.0), Finding("stale", "velho", 70.0, 0)]


@pytest.mark.parametrize("line", ["semscore", "m abc", "m 101", "m -1"])
def test_rejeita_linha_de_score_invalida(line: str) -> None:
    with pytest.raises(RatchetError, match="invalid_score_line"):
        parse_scores(line)


def test_rejeita_score_duplicado() -> None:
    with pytest.raises(RatchetError, match="duplicate_score"):
        parse_scores("m 10\nm 20\n")


def test_init_cria_baseline_ordenada_e_deterministica(tmp_path: Path) -> None:
    assert _run(tmp_path, "init", f"{_KEY_B}\n{_KEY_A}\n{_KEY_A}\n") == 0

    raw = (tmp_path / "baselines" / "demo.json").read_text(encoding="utf-8")
    assert raw.endswith("}\n")
    assert _baseline(tmp_path) == {
        "tool": "demo",
        "kind": "violations",
        "entries": {_KEY_A: 2, _KEY_B: 1},
    }
    assert list(json.loads(raw)["entries"]) == [_KEY_A, _KEY_B]


def test_init_recusa_baseline_existente(tmp_path: Path) -> None:
    _run(tmp_path, "init", f"{_KEY_A}\n")

    assert _run(tmp_path, "init", "") == 2


def test_check_sem_baseline_sai_com_erro_de_configuracao(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    assert _run(tmp_path, "check", f"{_KEY_A}\n") == 2
    assert "baseline_missing" in caplog.text


def test_check_regressao_reporta_chave_e_falha(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    _run(tmp_path, "init", f"{_KEY_A}\n")

    assert _run(tmp_path, "check", f"{_KEY_A}\n{_KEY_B}\n") == 1
    assert f"ratchet_regression tool=demo key={_KEY_B} baseline=0 current=1" in caplog.text


def test_check_stale_traz_comando_de_update(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    _run(tmp_path, "init", f"{_KEY_A}\n{_KEY_B}\n")

    assert _run(tmp_path, "check", f"{_KEY_A}\n") == 1
    assert "ratchet_stale tool=demo" in caplog.text
    assert "RATCHET_MODE=update bash scripts/quality/checks.d/99-demo.sh" in caplog.text


def test_check_identico_passa(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="ratchet")
    _run(tmp_path, "init", f"{_KEY_A}\n")

    assert _run(tmp_path, "check", f"{_KEY_A}\n") == 0
    assert "ratchet_ok tool=demo entries=1" in caplog.text


def test_check_recusa_baseline_de_outro_tipo(tmp_path: Path) -> None:
    _run(tmp_path, "init", "m 50\n", "scores")

    assert _run(tmp_path, "check", f"{_KEY_A}\n") == 2


def test_update_encolhe_baseline(tmp_path: Path) -> None:
    _run(tmp_path, "init", f"{_KEY_A}\n{_KEY_B}\n")

    assert _run(tmp_path, "update", f"{_KEY_A}\n") == 0
    assert _baseline(tmp_path)["entries"] == {_KEY_A: 1}


def test_update_recusa_crescimento_sem_aceite_explicito(tmp_path: Path) -> None:
    _run(tmp_path, "init", f"{_KEY_A}\n")

    assert _run(tmp_path, "update", f"{_KEY_A}\n{_KEY_B}\n") == 1
    assert _baseline(tmp_path)["entries"] == {_KEY_A: 1}


def test_update_com_aceite_explicito_grava_crescimento(tmp_path: Path) -> None:
    _run(tmp_path, "init", f"{_KEY_A}\n")

    assert (
        _run(tmp_path, "update", f"{_KEY_A}\n{_KEY_B}\n", "violations", "--accept-regression") == 0
    )
    assert _baseline(tmp_path)["entries"] == {_KEY_A: 1, _KEY_B: 1}


def test_update_sem_baseline_exige_init(tmp_path: Path) -> None:
    assert _run(tmp_path, "update", f"{_KEY_A}\n") == 2


def test_scores_check_e_update_de_ponta_a_ponta(tmp_path: Path) -> None:
    _run(tmp_path, "init", "m 80\n", "scores")

    assert _run(tmp_path, "check", "m 79\n", "scores") == 1
    assert _run(tmp_path, "check", "m 79\n", "scores", "--tolerance", "1") == 0
    assert _run(tmp_path, "update", "m 85.555\n", "scores") == 0
    assert _baseline(tmp_path)["entries"] == {"m": 85.56}


def test_le_estado_atual_da_entrada_padrao(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import io

    _run(tmp_path, "init", f"{_KEY_A}\n")
    monkeypatch.setattr("sys.stdin", io.StringIO(f"{_KEY_A}\n"))
    args = ["check", "--tool", "demo", "--kind", "violations", "--current", "-"]

    assert main([*args, "--baseline-dir", str(tmp_path / "baselines")]) == 0


@pytest.mark.parametrize("score", ["66.666666", "80.004", "85.555"])
def test_score_com_muitas_casas_converge_apos_init_e_update(tmp_path: Path, score: str) -> None:
    assert _run(tmp_path, "init", f"m {score}\n", "scores") == 0
    assert _run(tmp_path, "check", f"m {score}\n", "scores") == 0
    assert _run(tmp_path, "update", f"m {score}\n", "scores") == 0
    assert _run(tmp_path, "check", f"m {score}\n", "scores") == 0


def _base(tmp_path: Path, entries: dict[str, float]) -> Path:
    payload = {"tool": "demo", "kind": "violations", "entries": entries}
    return _write(tmp_path / "base.json", json.dumps(payload))


def _accepted(tmp_path: Path, text: str) -> Path:
    return _write(tmp_path / "accepted.txt", text)


def test_crescimento_contra_a_base_falha_mesmo_com_baseline_do_pr_atualizada(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    _run(tmp_path, "init", f"{_KEY_A}\n{_KEY_B}\n")
    base = _base(tmp_path, {_KEY_A: 1})
    accepted = _accepted(tmp_path, "")

    rc = _run(
        tmp_path,
        "check",
        f"{_KEY_A}\n{_KEY_B}\n",
        "violations",
        "--base-baseline",
        str(base),
        "--accepted",
        str(accepted),
    )

    assert rc == 1
    assert f"ratchet_regression tool=demo key={_KEY_B} baseline=0 current=1" in caplog.text
    assert "quality/accepted-regressions.txt" in caplog.text


def test_crescimento_aceito_com_motivo_no_arquivo_versionado_passa(tmp_path: Path) -> None:
    _run(tmp_path, "init", f"{_KEY_A}\n{_KEY_B}\n")
    base = _base(tmp_path, {_KEY_A: 1})
    accepted = _accepted(tmp_path, f"# comentario\ndemo {_KEY_B} 1 rename de legado sem mudanca\n")

    rc = _run(
        tmp_path,
        "check",
        f"{_KEY_A}\n{_KEY_B}\n",
        "violations",
        "--base-baseline",
        str(base),
        "--accepted",
        str(accepted),
    )

    assert rc == 0


def test_aceite_de_outra_ferramenta_ou_sem_motivo_nao_vale(tmp_path: Path) -> None:
    _run(tmp_path, "init", f"{_KEY_A}\n{_KEY_B}\n")
    base = _base(tmp_path, {_KEY_A: 1})
    outra = _accepted(tmp_path, f"outra {_KEY_B} 1 motivo\n")
    args = ("--base-baseline", str(base), "--accepted")

    assert _run(tmp_path, "check", f"{_KEY_A}\n{_KEY_B}\n", "violations", *args, str(outra)) == 1
    sem_motivo = _accepted(tmp_path, f"demo {_KEY_B} 1\n")
    assert (
        _run(tmp_path, "check", f"{_KEY_A}\n{_KEY_B}\n", "violations", *args, str(sem_motivo)) == 2
    )


def test_base_sem_baseline_da_ferramenta_compara_so_com_o_pr(tmp_path: Path) -> None:
    _run(tmp_path, "init", f"{_KEY_A}\n")

    rc = _run(
        tmp_path,
        "check",
        f"{_KEY_A}\n",
        "violations",
        "--base-baseline",
        str(tmp_path / "ausente.json"),
        "--accepted",
        str(tmp_path / "x.txt"),
    )

    assert rc == 0


def test_stale_continua_medido_contra_a_baseline_do_pr(tmp_path: Path) -> None:
    _run(tmp_path, "init", f"{_KEY_A}\n{_KEY_B}\n")
    base = _base(tmp_path, {_KEY_A: 1, _KEY_B: 1})

    rc = _run(
        tmp_path,
        "check",
        f"{_KEY_A}\n",
        "violations",
        "--base-baseline",
        str(base),
        "--accepted",
        str(tmp_path / "x.txt"),
    )

    assert rc == 1


def test_score_que_cai_contra_a_base_falha(tmp_path: Path) -> None:
    _run(tmp_path, "init", "m 70\n", "scores")
    payload = {"tool": "demo", "kind": "scores", "entries": {"m": 80.0}}
    base = _write(tmp_path / "base.json", json.dumps(payload))

    rc = _run(
        tmp_path,
        "check",
        "m 70\n",
        "scores",
        "--base-baseline",
        str(base),
        "--accepted",
        str(tmp_path / "x.txt"),
    )

    assert rc == 1


def _check_com_aceite(tmp_path: Path, current: str, accepted: str, base_accepted: str) -> int:
    base = _base(tmp_path, {_KEY_A: 1})
    novo = _write(tmp_path / "accepted.txt", accepted)
    antigo = _write(tmp_path / "base-accepted.txt", base_accepted)
    return _run(
        tmp_path,
        "check",
        current,
        "violations",
        "--base-baseline",
        str(base),
        "--accepted",
        str(novo),
        "--base-accepted",
        str(antigo),
    )


def test_aceite_herdado_da_base_nao_libera_crescimento_novo(tmp_path: Path) -> None:
    _run(tmp_path, "init", f"{_KEY_A}\n{_KEY_B}\n")
    linha = f"demo {_KEY_B} 1 rename antigo\n"

    assert _check_com_aceite(tmp_path, f"{_KEY_A}\n{_KEY_B}\n", linha, linha) == 1


def test_aceite_adicionado_no_pr_libera_ate_a_contagem_declarada(tmp_path: Path) -> None:
    _run(tmp_path, "init", f"{_KEY_A}\n{_KEY_B}\n{_KEY_B}\n")
    current = f"{_KEY_A}\n{_KEY_B}\n{_KEY_B}\n"

    assert _check_com_aceite(tmp_path, current, f"demo {_KEY_B} 1 motivo\n", "") == 1
    assert _check_com_aceite(tmp_path, current, f"demo {_KEY_B} 2 motivo\n", "") == 0


@pytest.mark.parametrize("count", ["0", "-1", "x", "1.5"])
def test_rejeita_contagem_invalida_no_aceite(tmp_path: Path, count: str) -> None:
    _run(tmp_path, "init", f"{_KEY_A}\n{_KEY_B}\n")

    rc = _check_com_aceite(tmp_path, f"{_KEY_A}\n{_KEY_B}\n", f"demo {_KEY_B} {count} m\n", "")

    assert rc == 2


def _check_score_contra_a_base(tmp_path: Path, current: float, base: float, accepted: str) -> int:
    _run(tmp_path, "init", f"m {current}\n", "scores")
    payload = {"tool": "demo", "kind": "scores", "entries": {"m": base}}
    base_path = _write(tmp_path / "base.json", json.dumps(payload))
    novo = _write(tmp_path / "accepted.txt", accepted)
    return _run(
        tmp_path,
        "check",
        f"m {current}\n",
        "scores",
        "--base-baseline",
        str(base_path),
        "--accepted",
        str(novo),
    )


def test_score_que_cai_a_zero_contra_a_base_falha_sem_aceite(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    assert _check_score_contra_a_base(tmp_path, current=0, base=79.63, accepted="") == 1
    assert "ratchet_regression tool=demo key=m baseline=79.63 current=0" in caplog.text


@pytest.mark.parametrize(("current", "rc"), [(60.0, 0), (50.0, 0), (30.0, 1)])
def test_aceite_de_score_e_um_piso(tmp_path: Path, current: float, rc: int) -> None:
    aceite = "demo m 50 testes do modulo reescritos\n"

    assert _check_score_contra_a_base(tmp_path, current=current, base=80, accepted=aceite) == rc


def test_aceite_de_score_aceita_piso_decimal(tmp_path: Path) -> None:
    aceite = "demo m 84.49 queda do QLT-04\n"

    assert _check_score_contra_a_base(tmp_path, current=84.49, base=84.51, accepted=aceite) == 0


@pytest.mark.parametrize("floor", ["x", "-1", "100.5", "nan"])
def test_rejeita_piso_de_score_invalido_no_aceite(tmp_path: Path, floor: str) -> None:
    aceite = f"demo m {floor} motivo\n"

    assert _check_score_contra_a_base(tmp_path, current=70, base=80, accepted=aceite) == 2


def test_update_de_score_nao_grava_queda_dentro_da_tolerancia(tmp_path: Path) -> None:
    _run(tmp_path, "init", "m 87.59\n", "scores")

    assert _run(tmp_path, "check", "m 87.09\n", "scores", "--tolerance", "1") == 0
    assert _run(tmp_path, "update", "m 87.09\n", "scores", "--tolerance", "1") == 0
    assert _baseline(tmp_path)["entries"] == {"m": 87.59}


def test_update_de_score_grava_subida_chave_nova_e_remove_chave_sumida(tmp_path: Path) -> None:
    _run(tmp_path, "init", "m 80\nn 50\n", "scores")

    assert _run(tmp_path, "update", "m 85\no 30\n", "scores", "--tolerance", "1") == 0
    assert _baseline(tmp_path)["entries"] == {"m": 85.0, "o": 30.0}


@pytest.mark.parametrize("current", [79.5, 70.0])
def test_update_de_score_com_aceite_explicito_grava_a_queda(tmp_path: Path, current: float) -> None:
    _run(tmp_path, "init", "m 80\n", "scores")

    args = ("scores", "--tolerance", "1", "--accept-regression")
    assert _run(tmp_path, "update", f"m {current}\n", *args) == 0
    assert _baseline(tmp_path)["entries"] == {"m": current}

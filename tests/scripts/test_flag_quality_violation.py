"""Tests for scripts/flag_quality_violation.py."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest


@patch("subprocess.run")
def test_aplica_label_em_pr_context(mock_run, monkeypatch):
    from scripts.flag_quality_violation import flag

    mock_run.return_value = MagicMock(returncode=0)
    monkeypatch.setenv("GITHUB_TOKEN", "fake")
    monkeypatch.setenv("PR_NUMBER", "42")

    with pytest.raises(SystemExit) as exc:
        flag(kind="quality-heavy", details="nightly.d")

    assert exc.value.code == 1
    call_args = mock_run.call_args_list
    assert any("--add-label" in str(c) and "needs-quality-review" in str(c) for c in call_args)


@patch("subprocess.run")
def test_escreve_step_summary(mock_run, monkeypatch, tmp_path):
    from scripts.flag_quality_violation import flag

    summary = tmp_path / "summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
    monkeypatch.setenv("GITHUB_TOKEN", "fake")
    monkeypatch.setenv("PR_NUMBER", "42")
    mock_run.return_value = MagicMock(returncode=0)

    with pytest.raises(SystemExit):
        flag(kind="quality-heavy", details="test_xyz failed")

    content = summary.read_text()
    assert "quality-heavy" in content
    assert "test_xyz failed" in content


def test_no_gh_token_still_exits_on_violation(monkeypatch):
    from scripts.flag_quality_violation import flag

    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    monkeypatch.delenv("PR_NUMBER", raising=False)

    with pytest.raises(SystemExit) as exc:
        flag(kind="quality-heavy", details="nightly.d")
    assert exc.value.code == 1

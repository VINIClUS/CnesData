"""Root conftest: fixtures compartilhadas e perfil Hypothesis escolhido por HYPOTHESIS_PROFILE.

Defined inline (no `from tests.conftest import ...`) to avoid pytest
module-discovery conflicts with `apps/*/tests/` dirs that lack `__init__.py`.
"""

from __future__ import annotations

import os
from importlib.util import find_spec

import pytest

_PROFILE_ENV = "HYPOTHESIS_PROFILE"


def _load_hypothesis_profile() -> None:
    from hypothesis import settings

    builtin_ci = settings.get_profile("ci")
    detected = "ci" if settings.get_current_profile_name() == "ci" else "dev"
    settings.register_profile("dev", parent=settings.get_profile("default"))
    settings.register_profile("ci", parent=builtin_ci, derandomize=True)
    settings.register_profile("nightly", parent=builtin_ci, derandomize=False, max_examples=1000)
    settings.register_profile("crosshair", backend="crosshair", deadline=None)
    settings.load_profile(os.environ.get(_PROFILE_ENV) or detected)


# The chaos jobs in python-quality.yml install pytest without hypothesis.
if find_spec("hypothesis") is not None:
    _load_hypothesis_profile()


@pytest.fixture
def assert_query_limit():
    def _check(response, limit: int = 15) -> None:
        count = int(response.headers.get("X-Query-Count", "0"))
        assert count <= limit, f"n_plus_1_violation count={count} limit={limit}"

    return _check


__all__ = ["assert_query_limit"]

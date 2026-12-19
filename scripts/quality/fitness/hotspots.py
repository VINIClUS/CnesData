"""Hotspots: churn do git (commits por arquivo) vezes complexidade; só relatório."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping


@dataclass(frozen=True)
class Hotspot:
    path: str
    churn: int
    complexity: int

    @property
    def score(self) -> int:
        """Returns: churn x complexidade."""
        return self.churn * self.complexity


def churn(log: str) -> Counter[str]:
    """Args: saída de `git log --format= --name-only`.
    Returns: nº de commits que tocaram cada arquivo.
    """
    return Counter(line.strip() for line in log.splitlines() if line.strip())


def hotspots(
    changes: Mapping[str, int], complexity: Mapping[str, int], limit: int
) -> list[Hotspot]:
    """Returns: os `limit` arquivos com maior churn x complexidade, só os que têm complexidade."""
    found = [
        Hotspot(path, changes[path], value)
        for path, value in complexity.items()
        if changes.get(path, 0) and value
    ]
    found.sort(key=lambda spot: (-spot.score, spot.path))
    return found[:limit]

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class _DSU:
    parent: dict[int, int] = field(default_factory=dict)
    size: dict[int, int] = field(default_factory=dict)

    def add(self, node: int) -> None:
        if node not in self.parent:
            self.parent[node] = node
            self.size[node] = 1

    def find(self, node: int) -> int:
        root = node
        while self.parent[root] != root:
            root = self.parent[root]
        while self.parent[node] != root:
            self.parent[node], node = root, self.parent[node]
        return root

    def union(self, a: int, b: int) -> int:
        """Merge components and return the surviving root."""
        ra, rb = self.find(a), self.find(b)
        if ra == rb:
            return ra
        if self.size[ra] < self.size[rb]:
            ra, rb = rb, ra
        self.parent[rb] = ra
        self.size[ra] += self.size[rb]
        return ra


class IdentityGraph:
    def __init__(self) -> None:
        self._dsu = _DSU()
        self._merges: list[tuple[int, int]] = []  # (loser_id, winner_id)

    def add(self, user_id: int) -> None:
        self._dsu.add(user_id)

    def union(self, a: int, b: int) -> int:
        if a == b:
            self._dsu.add(a)
            return a
        self._dsu.add(a)
        self._dsu.add(b)
        before_a, before_b = self._dsu.find(a), self._dsu.find(b)
        winner = self._dsu.union(a, b)
        loser = before_b if winner == before_a else before_a
        if loser != winner:
            self._merges.append((loser, winner))
        return winner

    def representative(self, user_id: int) -> int:
        self._dsu.add(user_id)
        return self._dsu.find(user_id)

    def merges(self) -> list[tuple[int, int]]:
        """Compress chained merges so each loser maps to its final root."""
        return [
            (loser, self._dsu.find(loser))
            for loser, _ in self._merges
            if self._dsu.find(loser) != loser
        ]

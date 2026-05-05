from __future__ import annotations

from identity_resolution.domain.identity_graph import IdentityGraph


def test_transitive_merge() -> None:
    """A unifies with B (shared IP), B unifies with C (shared checkout) →
    A, B, C must collapse into one canonical user."""
    g = IdentityGraph()
    a, b, c = 1, 2, 3
    g.union(a, b)
    g.union(b, c)
    assert g.representative(a) == g.representative(b) == g.representative(c)


def test_no_op_self_union() -> None:
    g = IdentityGraph()
    g.union(7, 7)
    assert g.representative(7) == 7
    assert g.merges() == []


def test_merges_track_loser() -> None:
    g = IdentityGraph()
    g.union(10, 20)
    losers = [loser for loser, _ in g.merges()]
    # Exactly one of the two should be the loser.
    assert losers in ([10], [20])

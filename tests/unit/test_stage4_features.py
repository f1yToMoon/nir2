from pathlib import Path

from capl.conflicts import ConflictContext, ConflictMatrix
from capl.features import CommitObservation, poisson_probability, recent_conflicts

MATRIX = Path(__file__).resolve().parents[2] / "config" / "conflict_matrix.yaml"
PART = "dt=2026-11-30/key_bucket=1"


def test_recent_conflicts_require_both_timestamps_and_count_each_commit_once():
    matrix = ConflictMatrix(MATRIX)
    parts = frozenset({PART})
    events = [
        CommitObservation(1, 90, 95, "rewrite_data", parts),
        CommitObservation(1, 90, 95, "rewrite_data", parts),
        CommitObservation(2, 90, 101, "rewrite_data", parts),
        CommitObservation(3, 100, 100, "rewrite_data", parts),
        CommitObservation(4, 79, 90, "rewrite_data", parts),
        CommitObservation(5, 80, 100, "append", parts),
        CommitObservation(6, 89, 99, "rewrite_data", frozenset({"another"})),
    ]
    args = (matrix, ConflictContext("cow_dml"), parts, events, 100, 20)
    assert recent_conflicts(*args) == {1: parts, 5: parts}
    assert poisson_probability(2, 20, 30) > 0.9
    assert not recent_conflicts(matrix, ConflictContext("append"), parts, events, 100, 20)


def test_conflict_rules_use_format_and_isolation():
    matrix = ConflictMatrix(MATRIX)
    assert "append" in matrix.competitors(ConflictContext("mor_delete"))
    assert "append" not in matrix.competitors(ConflictContext("mor_delete", "snapshot"))
    assert "mor_delete" not in matrix.competitors(ConflictContext("mor_delete", format_version=2))
    assert "mor_delete" in matrix.competitors(ConflictContext("mor_delete", format_version=3))
    assert "stream_upsert" not in matrix.competitors(ConflictContext("rewrite_data"))
    assert "stream_upsert" in matrix.competitors(
        ConflictContext("rewrite_data", rewrite_use_starting_sequence_number=False),
    )

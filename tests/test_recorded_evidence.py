"""Checks that no recorded engine result is stale without a visible ledger entry."""

from __future__ import annotations

import pytest
from recorded_evidence import (
    LEDGER_PATH,
    RECORDED_ENGINES,
    SectionEvidence,
    _read_ledger,
    describe_mismatch,
    find_stale_records,
    find_stale_sections,
)

CLOUD_ENGINES = sorted(
    name for name, engine in RECORDED_ENGINES.items() if engine.needs_credentials
)
LOCAL_ENGINES = sorted(set(RECORDED_ENGINES) - set(CLOUD_ENGINES))


@pytest.mark.parametrize("engine", LOCAL_ENGINES)
def test_local_engine_records_are_current(engine: str) -> None:
    """Checks that every record of a Docker engine still matches the compiler output.

    Args:
        engine: Engine that the recorder starts in Docker.
    """
    mismatch = describe_mismatch({}, find_stale_sections(engine))
    assert not mismatch, f"run just record-{engine}: {mismatch}"


@pytest.mark.parametrize("engine", CLOUD_ENGINES)
def test_stale_cloud_records_equal_the_ledger(engine: str) -> None:
    """Checks that the ledger names each stale cloud record and no current one.

    Args:
        engine: Engine that needs cloud credentials.
    """
    expected = _read_ledger().get(engine, {})
    mismatch = describe_mismatch(expected, find_stale_sections(engine))
    assert not mismatch, (
        f"run just record-{engine}, or run just stale-records and commit "
        f"{LEDGER_PATH.name}: {mismatch}"
    )


def test_ledger_lists_cloud_engines_only() -> None:
    """Checks that a Docker engine cannot hide a stale record in the ledger."""
    assert _read_ledger().keys() <= set(CLOUD_ENGINES)


def test_stale_records_cover_changed_new_and_removed_keys() -> None:
    """Checks that each kind of drift is reported and that equal texts are not."""
    evidence = SectionEvidence(
        {"equal": "SELECT 1", "changed": "SELECT 1", "removed": "SELECT 1"},
        {"equal": "SELECT 1", "changed": "SELECT 2", "new": "SELECT 3"},
    )
    stale = find_stale_records(evidence)
    assert stale.keys() == {"changed", "removed", "new"}
    assert stale["removed"] is None
    assert stale["changed"] is not None
    assert stale["changed"] != stale["new"]


def test_mismatch_reports_a_second_change_and_a_refreshed_record() -> None:
    """Checks that a listed key fails again when its SQL changes or its record is current."""
    expected = {"vectors": {"changed": "aaaa", "refreshed": "bbbb", "removed": None}}
    observed = {"vectors": {"changed": "cccc", "removed": None}}
    assert describe_mismatch(expected, expected) == []
    assert describe_mismatch(expected, observed) == [
        "vectors: 2 records (changed, refreshed)"
    ]
    assert describe_mismatch({"vectors": {}}, {"vectors": {"removed": None}}) == [
        "vectors: 1 records (removed)"
    ]

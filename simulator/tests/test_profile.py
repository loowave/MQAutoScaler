"""The fixed workload profile format: rows are ticks, columns are endpoints."""

from __future__ import annotations

import pytest

from mqsim.profile import ProfileColumn, ProfileError, load_profile

COLUMNS = (ProfileColumn(name="publish", node="ingest", interaction="publish"),)


def write(tmp_path, text: str):
    path = tmp_path / "profile.csv"
    path.write_text(text, encoding="utf-8")
    return path


def test_rows_are_ticks(tmp_path):
    profile = load_profile(write(tmp_path, "20\n20\n40\n"), COLUMNS)
    assert profile.ticks == 3
    assert profile.counts(0) == (20,)
    assert profile.counts(2) == (40,)
    assert profile.total_requests() == 80


def test_two_columns(tmp_path):
    columns = (
        ProfileColumn("publish", "ingest", "publish"),
        ProfileColumn("showcase", "showcase", "read"),
    )
    profile = load_profile(write(tmp_path, "1,2\n3,4\n"), columns)
    assert profile.counts(0) == (1, 2)
    assert profile.counts(1) == (3, 4)


def test_blank_lines_are_ignored(tmp_path):
    profile = load_profile(write(tmp_path, "10\n\n20\n  \n"), COLUMNS)
    assert profile.ticks == 2


def test_header_is_rejected(tmp_path):
    # The format has no header: only integer counts are valid fields.
    with pytest.raises(ProfileError, match="must be an integer"):
        load_profile(write(tmp_path, "publish\n10\n"), COLUMNS)


def test_negative_counts_are_rejected(tmp_path):
    with pytest.raises(ProfileError, match="must be >= 0"):
        load_profile(write(tmp_path, "-1\n"), COLUMNS)


def test_wrong_width_is_rejected(tmp_path):
    with pytest.raises(ProfileError, match="expected 1 column"):
        load_profile(write(tmp_path, "1,2\n"), COLUMNS)


def test_empty_profile_is_rejected(tmp_path):
    with pytest.raises(ProfileError, match="no data rows"):
        load_profile(write(tmp_path, "\n"), COLUMNS)


def test_duplicate_column_names_are_rejected(tmp_path):
    columns = (
        ProfileColumn("publish", "ingest", "publish"),
        ProfileColumn("publish", "ingest", "other"),
    )
    with pytest.raises(ProfileError, match="duplicate profile column"):
        load_profile(write(tmp_path, "1,2\n"), columns)


def test_at_least_one_column_is_required(tmp_path):
    with pytest.raises(ProfileError, match="at least one column"):
        load_profile(write(tmp_path, "1\n"), ())


def test_missing_file_is_reported(tmp_path):
    with pytest.raises(ProfileError, match="cannot read profile"):
        load_profile(tmp_path / "absent.csv", COLUMNS)

"""Unit test aturan validasi (functional + data quality)."""
from datetime import datetime
import pytest
from src.common.validation import check, check_device

NOW = datetime(2026, 12, 3, 12, 0, 0)
OK = {"event_id": "E1", "device_id": "D001", "recorded_at": "2026-12-03T10:00:00", "temperature": 25.5}


def test_valid_row():
    assert check(OK, NOW) is None


@pytest.mark.parametrize("patch,code", [
    ({"event_id": ""}, "EVENT_ID_MISSING"), ({"event_id": None}, "EVENT_ID_MISSING"),
    ({"temperature": None}, "TEMP_MISSING"), ({"temperature": "ERR"}, "TEMP_NOT_NUMBER"),
    ({"temperature": 99.9}, "TEMP_OUT_OF_RANGE"), ({"temperature": -0.1}, "TEMP_OUT_OF_RANGE"),
    ({"temperature": float("nan")}, "TEMP_OUT_OF_RANGE"),
    ({"recorded_at": "bukan-tanggal"}, "TIMESTAMP_INVALID"), ({"recorded_at": None}, "TIMESTAMP_INVALID"),
    ({"recorded_at": "2099-01-01T00:00:00"}, "TIMESTAMP_FUTURE"),
])
def test_invalid_rows(patch, code):
    assert check({**OK, **patch}, NOW) == code


def test_boundaries_are_valid():
    assert check({**OK, "temperature": 0}, NOW) is None
    assert check({**OK, "temperature": 50}, NOW) is None
    assert check({**OK, "temperature": "26.5"}, NOW) is None      # string numerik diterima


def test_device_checks():
    dev, st = {"D001": "R101", "D002": "R101"}, {"D001": "ACTIVE", "D002": "INACTIVE"}
    assert check_device("D001", dev, st) == (None, None)
    assert check_device("D002", dev, st)[0] == "INACTIVE_DEVICE"
    assert check_device("D999", dev, st)[0] == "UNREGISTERED_DEVICE"

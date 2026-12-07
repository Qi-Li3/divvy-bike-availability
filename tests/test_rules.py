from pathlib import Path
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from rules import is_valid_physical_status, is_shortage, is_duration_outlier


def test_low_availability_threshold_is_inclusive():
    assert is_shortage(0, True, 1, False)
    assert is_shortage(2, True, 1, False)
    assert not is_shortage(3, True, 1, False)


def test_invalid_or_virtual_station_is_not_a_shortage():
    assert not is_shortage(1, False, 1, False)
    assert not is_shortage(1, True, 0, False)
    assert not is_shortage(1, True, 1, True)
    assert not is_shortage(None, True, 1, False)


def test_duration_outlier_rule():
    assert not is_duration_outlier(3600)
    assert is_duration_outlier(86401)


def test_valid_status_rule():
    assert is_valid_physical_status(2, 1, 1, False)
    assert not is_valid_physical_status(None, 1, 1, False)
    assert not is_valid_physical_status(-1, 1, 1, False)

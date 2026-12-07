"""Pure-Python definitions of the project's business rules."""

def is_valid_physical_status(bikes_available, is_installed, is_renting, is_virtual_station):
    return (bikes_available is not None and bikes_available >= 0
            and is_installed == 1 and is_renting == 1 and is_virtual_station is False)


def is_shortage(bikes_available, is_installed, is_renting, is_virtual_station):
    return is_valid_physical_status(bikes_available, is_installed, is_renting, is_virtual_station) and bikes_available <= 2


def is_duration_outlier(duration_seconds):
    return duration_seconds is not None and duration_seconds > 24 * 60 * 60

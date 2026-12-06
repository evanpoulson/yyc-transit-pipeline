"""Bronze loader for the transit_schedule GTFS-ST feed."""

from base_loader import Loader
from schemas import TRANSIT_SCHEDULE_SCHEMAS

class TransitScheduleLoader(Loader):
    """"""

    source_name = "transit_schedule"
    source_path = f"raw/{source_name}/"
    data_schemas = {
        "agency": TRANSIT_SCHEDULE_SCHEMAS["agency"],
        "calendar": TRANSIT_SCHEDULE_SCHEMAS["calendar"],
        "calendar_dates": TRANSIT_SCHEDULE_SCHEMAS["calendar_dates"],
        "routes": TRANSIT_SCHEDULE_SCHEMAS["routes"],
        "shapes": TRANSIT_SCHEDULE_SCHEMAS["shapes"],
        "stop_times": TRANSIT_SCHEDULE_SCHEMAS["stop_times"],
        "stops": TRANSIT_SCHEDULE_SCHEMAS["stops"],
        "trips": TRANSIT_SCHEDULE_SCHEMAS["trips"]
    }
    raw_extension = "zip"
    max_in_flight = 1

    
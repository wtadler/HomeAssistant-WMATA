"""Tests for reading bus arrivals from WMATA's GTFS feeds."""

import importlib.util
import io
import sys
import zipfile
from pathlib import Path

from google.transit import gtfs_realtime_pb2

# Load gtfs.py on its own: the package's __init__ needs Home Assistant installed.
_spec = importlib.util.spec_from_file_location(
    "wmata_gtfs", Path(__file__).parents[1] / "custom_components" / "wmata" / "gtfs.py"
)
gtfs = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = gtfs
_spec.loader.exec_module(gtfs)
parse_static = gtfs.parse_static
predictions_at_stop = gtfs.predictions_at_stop

NOW = 1_800_000_000


def make_feed(*trips):
    """Build a GTFS-RT TripUpdates feed from (trip_id, route, vehicle, [(stop_id, arrival)])."""
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"
    for trip_id, route, vehicle, stops in trips:
        entity = feed.entity.add(id=trip_id)
        update = entity.trip_update
        update.trip.trip_id = trip_id
        update.trip.route_id = route
        update.vehicle.id = vehicle
        for stop_id, arrival in stops:
            stu = update.stop_time_update.add(stop_id=stop_id)
            if arrival is not None:
                stu.arrival.time = arrival
    return feed.SerializeToString()


def make_static_zip():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr(
            "trips.txt",
            "route_id,service_id,trip_id,trip_headsign,direction_id\n"
            "D32,S,T1,Fort Lincoln,0\n"
            "D74,S,T2,Rhode Island Av,0\n",
        )
        zf.writestr(
            "stops.txt",
            "stop_id,stop_code,stop_name,stop_lat,stop_lon\n"
            "1001264,1001264,11 St NW+K St NW,38.9,-77.0\n",
        )
        zf.writestr("stop_times.txt", "not read\n")
    return buf.getvalue()


def test_parse_static_reads_headsigns_and_stop_names():
    static = parse_static(make_static_zip())
    assert static.headsigns == {"T1": "Fort Lincoln", "T2": "Rhode Island Av"}
    assert static.stop_names == {"1001264": "11 St NW+K St NW"}


def test_predictions_at_stop_are_sorted_minutes_with_route_and_destination():
    feed = make_feed(
        ("T2", "D74", "4616", [("1001264", NOW + 21 * 60 + 30)]),
        ("T1", "D32", "2863", [("9999999", NOW + 60), ("1001264", NOW + 4 * 60)]),
    )
    static = parse_static(make_static_zip())

    assert predictions_at_stop(feed, "1001264", NOW, static.headsigns) == [
        {"RouteID": "D32", "DirectionText": "Fort Lincoln", "Minutes": 4, "VehicleID": "2863", "TripID": "T1"},
        {"RouteID": "D74", "DirectionText": "Rhode Island Av", "Minutes": 21, "VehicleID": "4616", "TripID": "T2"},
    ]


def test_predictions_skip_buses_that_already_left_and_updates_without_times():
    feed = make_feed(
        ("T1", "D32", "1", [("1001264", NOW - 90)]),
        ("T2", "D74", "2", [("1001264", None)]),
        ("T3", "D44", "3", [("1001264", NOW + 10)]),
    )
    result = predictions_at_stop(feed, "1001264", NOW, {})
    assert [(p["RouteID"], p["Minutes"], p["DirectionText"]) for p in result] == [("D44", 0, None)]

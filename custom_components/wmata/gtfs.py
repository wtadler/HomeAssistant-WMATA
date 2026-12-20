"""Read Metrobus arrivals from WMATA's GTFS feeds.

WMATA's older NextBusService jPredictions API has failed for every stop since
WMATA changed its bus feeds on December 9, 2026. The GTFS-Realtime TripUpdates
feed still works, and its stop_id is now the seven-digit stop code printed on
each stop sign, the same ID this integration's config entries already store.

This module has no Home Assistant imports, so it can be tested on its own.
Only stop and route IDs are relied on: WMATA says trip and service IDs may
change format again.
"""

from __future__ import annotations

import csv
import io
import zipfile
from dataclasses import dataclass, field

from google.transit import gtfs_realtime_pb2


@dataclass
class StaticData:
    """What the integration needs from the static GTFS schedule."""

    headsigns: dict[str, str] = field(default_factory=dict)  # trip_id -> destination
    stop_names: dict[str, str] = field(default_factory=dict)  # stop_id -> name


def _read_csv(zf: zipfile.ZipFile, name: str):
    with zf.open(name) as raw:
        yield from csv.DictReader(io.TextIOWrapper(raw, encoding="utf-8-sig"))


def parse_static(zip_bytes: bytes) -> StaticData:
    """Read trip destinations and stop names from a static GTFS zip.

    Only trips.txt and stops.txt are read; the much larger stop_times.txt is not.
    """
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        headsigns = {
            row["trip_id"]: row["trip_headsign"]
            for row in _read_csv(zf, "trips.txt")
            if row.get("trip_headsign")
        }
        stop_names = {row["stop_id"]: row["stop_name"] for row in _read_csv(zf, "stops.txt")}
    return StaticData(headsigns=headsigns, stop_names=stop_names)


def predictions_at_stop(
    feed_bytes: bytes, stop_id: str, now: float, headsigns: dict[str, str]
) -> list[dict]:
    """Return upcoming buses at one stop, soonest first.

    Each prediction has the keys the old jPredictions API returned, so the
    sensors' attributes keep their meaning: RouteID, DirectionText (the
    trip's destination), Minutes, VehicleID, and TripID.
    """
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(feed_bytes)

    predictions = []
    for entity in feed.entity:
        if not entity.HasField("trip_update"):
            continue
        update = entity.trip_update
        for stu in update.stop_time_update:
            if stu.stop_id != stop_id:
                continue
            when = stu.arrival.time or stu.departure.time
            if not when or when < now:
                continue
            trip_id = update.trip.trip_id
            predictions.append(
                {
                    "RouteID": update.trip.route_id,
                    "DirectionText": headsigns.get(trip_id),
                    "Minutes": int((when - now) // 60),
                    "VehicleID": update.vehicle.id or None,
                    "TripID": trip_id,
                }
            )
    predictions.sort(key=lambda p: p["Minutes"])
    return predictions

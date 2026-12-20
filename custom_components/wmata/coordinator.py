from .const import DEFAULT_SCAN_INTERVAL, DOMAIN, STATION_CODE_MAP, URL
from dataclasses import dataclass
from datetime import timedelta
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import CONF_API_KEY, CONF_ID
from homeassistant.core import HomeAssistant
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed
import asyncio
import logging
import time
import aiohttp

from .gtfs import StaticData, parse_static, predictions_at_stop

_LOGGER = logging.getLogger(__name__)

CONF_SERVICE_TYPE = "service_type"

BUS_REALTIME_URL = "https://api.wmata.com/gtfs/bus-gtfsrt-tripupdates.pb"
BUS_STATIC_URL = "https://api.wmata.com/gtfs/bus-gtfs-static.zip"
REALTIME_MAX_AGE = 20  # seconds; every bus stop entry shares one download
STATIC_MAX_AGE = 24 * 60 * 60  # the schedule file is about 30 MB, so fetch it daily


class BusFeedCache:
    """WMATA's bus GTFS feeds, downloaded once and shared by every bus stop entry."""

    def __init__(self, hass: HomeAssistant, headers: dict) -> None:
        self.hass = hass
        self.headers = headers
        self.static = StaticData()
        self._static_at = 0.0
        self._realtime = b""
        self._realtime_at = 0.0
        self._lock = asyncio.Lock()

    async def _download(self, url: str) -> bytes:
        session = async_get_clientsession(self.hass)
        async with session.get(url, headers=self.headers) as response:
            if response.status != 200:
                raise APIConnectionError(f"WMATA returned HTTP {response.status} for {url}")
            return await response.read()

    async def async_get(self) -> tuple[bytes, StaticData]:
        """Return the current TripUpdates feed and the schedule data."""
        async with self._lock:
            now = time.monotonic()
            if now - self._static_at > STATIC_MAX_AGE:
                try:
                    raw = await self._download(BUS_STATIC_URL)
                    self.static = await self.hass.async_add_executor_job(parse_static, raw)
                    self._static_at = now
                except Exception as err:  # keep the last schedule; destinations are optional
                    _LOGGER.warning("Could not load WMATA's bus schedule file: %s", err)
            if now - self._realtime_at > REALTIME_MAX_AGE:
                self._realtime = await self._download(BUS_REALTIME_URL)
                self._realtime_at = now
            return self._realtime, self.static


@dataclass
class APIData:
    """Class to hold api data"""
    next_buses: list
    next_trains: list


class WmataCoordinator(DataUpdateCoordinator):
    """Base coordinator class"""

    data: APIData

    def __init__(self, hass: HomeAssistant, config_entry: ConfigEntry) -> None:
        """Initialize coordinator class"""

        # Set variables from values entered in config flow setup
        self.unique_id = config_entry.entry_id
        self.api_key = config_entry.data[CONF_API_KEY]
        self.service_type = config_entry.data[CONF_SERVICE_TYPE]
        self.headers = {"api_key": self.api_key}

        # bus settings
        if self.service_type == "bus":
            self.bus_stop = config_entry.data[CONF_ID]
            self.bus_stop_name = None

        # train settings
        elif self.service_type == "train":
            self.station = config_entry.data[CONF_ID]
            self.station_name = STATION_CODE_MAP[self.station]

        self.connected: bool = False
        _LOGGER.debug(f"API key: {self.api_key}")
        _LOGGER.debug(f"API key type: {type(self.api_key)}")

        # set variables from options.  You need a default here incase options have not been set
        self.poll_interval = DEFAULT_SCAN_INTERVAL  # default to 1min

        # Initialize DataUpdateCoordinator
        super().__init__(
            hass,
            _LOGGER,
            name=f"{DOMAIN}",
            update_method=self.async_update_data,
            update_interval=timedelta(seconds=self.poll_interval),
        )

        # data formats:
        # next_buses = [{"RouteID": "S2", "DirectionText": "North to Silver Spring", "DirectionNum": "0", "Minutes": 3, "VehicleID": "5508", "TripID": "13291060"}, ...]
        # next_trains = [{"Destination": "Glenmont", "Line": "Red", "LocationName": "Glenmont", "Min": 3}, ...]
        self.next_buses = []
        self.next_trains = []

    async def async_initialize(self):
        """Asynchronously initialize additional attributes."""
        if self.service_type == "bus":
            _, static = await self._bus_feeds().async_get()
            self.bus_stop_name = static.stop_names.get(self.bus_stop, self.bus_stop)
            
            

    async def async_validate_api_key(self) -> bool:
        async with aiohttp.ClientSession() as session:
            async with session.get("https://api.wmata.com/Misc/Validate", headers=self.headers) as response:
                _LOGGER.debug(
                    f"API key validation response code: {response.status}")
                _LOGGER.debug(f"API key validation response: {response}")

                if response.status == 200:
                    _LOGGER.debug("API key successfully validated")
                    self.connected = True

                    return True

                raise APIAuthError("Invalid API key")

    async def async_update_data(self):
        """Fetch data from API endpoint.

        This is the place to pre-process the data to lookup tables
        so entities can quickly look up their data.
        """

        try:
            if not self.connected:
                await self.async_validate_api_key()

            if self.service_type == "train":
                next_trains = await self.async_get_next_trains_at_station(self.station)
                return APIData(next_trains=next_trains, next_buses=[])
            elif self.service_type == "bus":
                data = await self.async_get_bus_data_at_stop(self.bus_stop)
                next_buses = data["predictions"]
                return APIData(next_buses=next_buses, next_trains=[])

        except APIAuthError as err:
            _LOGGER.error(err)
            raise UpdateFailed(err) from err

        except Exception as err:
            # this will show entities as unavailable by raising UpdateFailed exception
            raise UpdateFailed(f"Error communicating with API: {err}") from err

    async def async_get_next_trains_at_station(self, station_code: str) -> list:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{URL}/StationPrediction.svc/json/GetPrediction/{station_code}", headers=self.headers) as response:
                train_predictions = await response.json()

                return train_predictions["Trains"]

    def _bus_feeds(self) -> BusFeedCache:
        domain_data = self.hass.data.setdefault(DOMAIN, {})
        if "_bus_feeds" not in domain_data:
            domain_data["_bus_feeds"] = BusFeedCache(self.hass, self.headers)
        return domain_data["_bus_feeds"]

    async def async_get_bus_data_at_stop(self, stop_code: str) -> dict:
        feed, static = await self._bus_feeds().async_get()
        return {
            "stop_name": static.stop_names.get(stop_code, stop_code),
            "predictions": await self.hass.async_add_executor_job(
                predictions_at_stop, feed, stop_code, time.time(), static.headsigns
            ),
        }



class APIAuthError(Exception):
    """Exception class for auth error."""


class APIConnectionError(Exception):
    """Exception class for connection error."""

"""SerpAPI client for Google Flights searches, built on the `serpapi` package.

Two kinds of search:
- FlightDealsQuery  (engine=google_flights_deals): cheap destinations from an airport
- FlightRouteQuery  (engine=google_flights): itineraries for one route on fixed dates

Usage:

    client = FlightDealsClient(api_key=self.env.SERPAPI_KEY)

    deals = client.fetch(FlightDealsQuery(departure_id="JFK", query="beach vacation"))
    route = client.fetch(FlightRouteQuery(departure_id="DFW", arrival_id="AUA",
                                          outbound_date="2027-03-07",
                                          return_date="2027-03-09"))
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field, replace
from datetime import date
from typing import Any, ClassVar, Iterable

import serpapi

FLIGHT_DEALS_ENGINE = "google_flights_deals"
FLIGHT_ROUTE_ENGINE = "google_flights"


class DealsSearchError(Exception):
    """A failed search (either engine). The message never contains the API key.

    serpapi's own HTTPError message includes the request URL, and that URL
    carries `api_key`, so errors are re-raised as this class without chaining.
    """

    def __init__(self, message: str, status: int | None = None, payload: Any = None):
        super().__init__(message)
        self.status = status
        self.payload = payload


SearchError = DealsSearchError


def _to_date(value, name: str) -> date | None:
    if value is None or isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value).strip())
    except ValueError:
        raise ValueError(f"{name} must be a date like 2027-03-07") from None


@dataclass(frozen=True, kw_only=True)
class _FlightQuery:
    """Settings shared by both engines. Field names mirror `search_configs`.

    Fields left as None are left out of the request, so SerpAPI's defaults
    apply. `extra` passes through any engine parameter not modelled here.
    """

    ENGINE: ClassVar[str]
    _FLAGS: ClassVar[tuple] = ("no_cache",)     # booleans sent only when True

    departure_id: str
    adults: int = 1
    children: int = 0
    infants_in_seat: int = 0
    infants_on_lap: int = 0
    stops: int | None = None          # stops_filter in the DB
    max_price: int | float | None = None
    trip_type: int | None = None      # 1 = round trip, 2 = one way; sent as "type"
    travel_class: int | None = None
    currency: str = "USD"
    gl: str | None = "us"
    hl: str | None = "en"
    no_cache: bool = False
    extra: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        code = (self.departure_id or "").strip().upper()
        if not code:
            raise ValueError("departure_id is required")
        object.__setattr__(self, "departure_id", code)
        object.__setattr__(self, "currency", self.currency.upper())

        for name in ("adults", "children", "infants_in_seat", "infants_on_lap"):
            if getattr(self, name) < 0:
                raise ValueError(f"{name} cannot be negative")
        if self.adults < 1:
            raise ValueError("at least one adult is required")
        if self.infants_on_lap > self.adults:
            raise ValueError("each lap infant needs an adult")
        if self.max_price is not None and self.max_price <= 0:
            raise ValueError("max_price must be positive")

    def with_departure(self, departure_id: str):
        """Copy of this query from a different departure airport."""
        return replace(self, departure_id=departure_id)

    def to_params(self) -> dict[str, str]:
        """SerpAPI search parameters, including the engine (not the api_key)."""
        values = asdict(self)
        extra = values.pop("extra")
        values["type"] = values.pop("trip_type")
        for flag in self._FLAGS:
            values[flag] = values[flag] or None
        params: dict[str, Any] = {k: v for k, v in values.items() if v is not None}
        params.update(extra)
        params["engine"] = self.ENGINE
        return {k: _to_param_str(v) for k, v in params.items()}

    def config_key(self) -> dict[str, Any]:
        """Every column that identifies a row in `search_configs` (no airports)."""
        return {
            "engine": self.ENGINE,
            "query": None,
            "trip_type": self.trip_type,
            "adults": self.adults,
            "children": self.children,
            "infants_in_seat": self.infants_in_seat,
            "infants_on_lap": self.infants_on_lap,
            "stops_filter": self.stops,
            "max_price": self.max_price,
            "travel_class": self.travel_class,
            "currency": self.currency,
            "gl": self.gl,
            "hl": self.hl,
            "outbound_date": None,
            "return_date": None,
            "sort_by": None,
            "deep_search": False,
        }


@dataclass(frozen=True, kw_only=True)
class FlightDealsQuery(_FlightQuery):
    """engine=google_flights_deals: destinations on sale from one airport."""

    ENGINE: ClassVar[str] = FLIGHT_DEALS_ENGINE

    query: str | None = None

    def config_key(self) -> dict[str, Any]:
        return {**super().config_key(), "query": self.query}


@dataclass(frozen=True, kw_only=True)
class FlightRouteQuery(_FlightQuery):
    """engine=google_flights: itineraries from one airport to another on fixed dates.

    A return_date makes it a round trip (type 1); without one it's one way
    (type 2). Multi-city (type 3) isn't supported.
    """

    ENGINE: ClassVar[str] = FLIGHT_ROUTE_ENGINE
    _FLAGS: ClassVar[tuple] = ("no_cache", "deep_search")

    arrival_id: str | None = None      # required; defaults only so a missing
    outbound_date: date | str | None = None   # value gets a clear ValueError
    return_date: date | str | None = None
    sort_by: int | None = None        # 1 top flights, 2 price, 3 departure, ...
    deep_search: bool = False

    def __post_init__(self):
        super().__post_init__()
        arrival = (self.arrival_id or "").strip().upper()
        if not arrival:
            raise ValueError("arrival_id is required")
        if arrival == self.departure_id:
            raise ValueError("arrival_id must differ from departure_id")
        object.__setattr__(self, "arrival_id", arrival)

        outbound = _to_date(self.outbound_date, "outbound_date")
        if outbound is None:
            raise ValueError("outbound_date is required")
        ret = _to_date(self.return_date, "return_date")
        if ret is not None and ret < outbound:
            raise ValueError("return_date cannot be before outbound_date")
        object.__setattr__(self, "outbound_date", outbound)
        object.__setattr__(self, "return_date", ret)

        trip_type = self.trip_type if self.trip_type is not None else (1 if ret else 2)
        if trip_type == 1 and ret is None:
            raise ValueError("a round trip (trip_type 1) needs a return_date")
        if trip_type == 2 and ret is not None:
            raise ValueError("a one-way trip (trip_type 2) can't have a return_date")
        if trip_type not in (1, 2):
            raise ValueError("trip_type must be 1 (round trip) or 2 (one way)")
        object.__setattr__(self, "trip_type", trip_type)

    def with_arrival(self, arrival_id: str) -> "FlightRouteQuery":
        return replace(self, arrival_id=arrival_id)

    def config_key(self) -> dict[str, Any]:
        return {
            **super().config_key(),
            "outbound_date": self.outbound_date,
            "return_date": self.return_date,
            "sort_by": self.sort_by,
            "deep_search": self.deep_search,
        }


def _to_param_str(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, date):
        return value.isoformat()
    return str(value)


class FlightDealsClient:
    """Wraps `serpapi.Client` for both flight engines."""

    def __init__(self, api_key: str, *, timeout: float | None = 30):
        if not api_key:
            raise ValueError("SerpAPI key is missing")
        self._client = serpapi.Client(api_key=str(api_key), timeout=timeout)

    def search(self, params: dict[str, Any]) -> dict:
        """Run any SerpAPI search (params must include `engine`); returns a plain dict."""
        try:
            results = self._client.search(dict(params))
        except serpapi.HTTPError as e:
            status = e.status_code if e.status_code != -1 else None
            raise DealsSearchError(
                e.error or f"SerpAPI request failed (HTTP {status or 'connection error'})",
                status=status,
            ) from None
        except serpapi.TimeoutError:
            raise DealsSearchError("SerpAPI request timed out") from None

        if not isinstance(results, serpapi.SerpResults):
            raise DealsSearchError("SerpAPI returned a non-JSON response")
        data = results.as_dict()

        if "error" in data:
            raise DealsSearchError(data["error"], payload=data)
        status = data.get("search_metadata", {}).get("status")
        if status and status != "Success":
            raise DealsSearchError(f"SerpAPI search status: {status}", payload=data)
        return data

    def fetch(self, query: _FlightQuery) -> dict:
        """Run one search of either kind; the query names its own engine."""
        return self.search(query.to_params())

    def fetch_deals(self, query: _FlightQuery) -> dict:
        """Kept for existing callers; same as fetch()."""
        return self.fetch(query)

    def fetch_deals_for_departures(
        self, query: _FlightQuery, departure_ids: Iterable[str]
    ) -> dict[str, dict | DealsSearchError]:
        """Run one query from several airports.

        Returns {airport_code: json_or_error}, so one failing airport doesn't
        lose the results of the others.
        """
        return self.fetch_many(query.with_departure(c) for c in departure_ids)

    def fetch_many(
        self, queries: Iterable[_FlightQuery]
    ) -> dict[str, dict | DealsSearchError]:
        """Run several queries one after another, keyed by departure airport.

        serpapi.Client is synchronous, so these run in sequence. Queries sharing
        a departure airport would overwrite each other's key; call fetch()
        directly when mixing queries per airport.
        """
        results: dict[str, dict | DealsSearchError] = {}
        for q in queries:
            try:
                results[q.departure_id] = self.fetch_deals(q)
            except DealsSearchError as e:
                results[q.departure_id] = e
        return results


FlightSearchClient = FlightDealsClient

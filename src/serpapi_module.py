"""SerpAPI client for the Google Flights Deals engine, built on the `serpapi` package.

Usage:

    client = FlightDealsClient(api_key=self.env.SERPAPI_KEY)

    query = FlightDealsQuery(
        departure_id="JFK",
        query="beach vacation",
        adults=3,
        stops=0,
        max_price=800,
    )
    data = client.fetch_deals(query)

    # Same search from several airports:
    results = client.fetch_deals_for_departures(query, ["JFK", "EWR", "LGA"])
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field, replace
from typing import Any, Iterable

import serpapi

FLIGHT_DEALS_ENGINE = "google_flights_deals"


class DealsSearchError(Exception):
    """A failed search. The message never contains the API key.

    serpapi's own HTTPError message includes the request URL, and that URL
    carries `api_key`, so errors are re-raised as this class without chaining.
    """

    def __init__(self, message: str, status: int | None = None, payload: Any = None):
        super().__init__(message)
        self.status = status
        self.payload = payload


@dataclass(frozen=True)
class FlightDealsQuery:
    """One deals search. Field names mirror the `search_configs` table.

    Fields left as None are left out of the request, so SerpAPI's defaults
    apply. `extra` passes through any engine parameter not modelled here.
    """

    departure_id: str
    query: str | None = None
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
        code = self.departure_id.strip().upper()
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

    def with_departure(self, departure_id: str) -> "FlightDealsQuery":
        """Copy of this query from a different departure airport."""
        return replace(self, departure_id=departure_id)

    def to_params(self) -> dict[str, str]:
        """SerpAPI search parameters, including the engine (not the api_key)."""
        values = asdict(self)
        extra = values.pop("extra")
        values["type"] = values.pop("trip_type")
        values["no_cache"] = values["no_cache"] or None  # only send when True

        params: dict[str, Any] = {k: v for k, v in values.items() if v is not None}
        params.update(extra)
        params["engine"] = FLIGHT_DEALS_ENGINE
        return {k: _to_param_str(v) for k, v in params.items()}

    def config_key(self) -> dict[str, Any]:
        """The fields that identify a row in `search_configs` (no airport)."""
        return {
            "query": self.query,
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
        }


def _to_param_str(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


class FlightDealsClient:
    """Wraps `serpapi.Client` for flight-deal searches."""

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

    def fetch_deals(self, query: FlightDealsQuery) -> dict:
        """Fetch flight deals for one query; returns SerpAPI's JSON as a dict."""
        return self.search(query.to_params())

    def fetch_deals_for_departures(
        self, query: FlightDealsQuery, departure_ids: Iterable[str]
    ) -> dict[str, dict | DealsSearchError]:
        """Run one query from several airports.

        Returns {airport_code: json_or_error}, so one failing airport doesn't
        lose the results of the others.
        """
        return self.fetch_many(query.with_departure(c) for c in departure_ids)

    def fetch_many(
        self, queries: Iterable[FlightDealsQuery]
    ) -> dict[str, dict | DealsSearchError]:
        """Run several queries one after another, keyed by departure airport.

        serpapi.Client is synchronous, so these run in sequence. Queries sharing
        a departure airport would overwrite each other's key; call fetch_deals
        directly when mixing queries per airport.
        """
        results: dict[str, dict | DealsSearchError] = {}
        for q in queries:
            try:
                results[q.departure_id] = self.fetch_deals(q)
            except DealsSearchError as e:
                results[q.departure_id] = e
        return results

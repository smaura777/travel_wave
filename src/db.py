"""Database layer: schema, connection, saving SerpAPI responses, error log.

Nothing here builds HTTP responses; entry.py does that.
"""

from urllib.parse import urlparse, parse_qs
from datetime import date, datetime, timezone
from decimal import Decimal
import json
import traceback

import asyncpg


# ---------------------------------------------------------------------------
# Schema: every statement is idempotent (IF NOT EXISTS / OR REPLACE), so it
# is safe to run repeatedly. Order matters because of foreign keys.
# Requires Postgres 15+ (NULLS NOT DISTINCT) - Neon's default is fine.
# ---------------------------------------------------------------------------
SCHEMA_STATEMENTS = [
    # --- Lookup tables -----------------------------------------------------
    """
    CREATE TABLE IF NOT EXISTS airports (
        code        CHAR(3) PRIMARY KEY,
        name        TEXT,
        city        TEXT,
        city_kgmid  TEXT,
        country     TEXT,
        lat         NUMERIC(9,6),
        lng         NUMERIC(9,6)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS airlines (
        code  VARCHAR(3) PRIMARY KEY,
        name  TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS destinations (
        destination_id  TEXT PRIMARY KEY,
        name            TEXT NOT NULL,
        country         TEXT,
        description     TEXT,
        highlights      TEXT,
        thumbnail_url   TEXT,
        updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,

    # --- Saved search definitions (one config x many departure airports) ---
    """
    CREATE TABLE IF NOT EXISTS search_configs (
        id               SERIAL PRIMARY KEY,
        query            TEXT,
        trip_type        SMALLINT,              -- 1 = round trip, 2 = one way
        adults           SMALLINT NOT NULL DEFAULT 1,
        children         SMALLINT NOT NULL DEFAULT 0,
        infants_in_seat  SMALLINT NOT NULL DEFAULT 0,
        infants_on_lap   SMALLINT NOT NULL DEFAULT 0,
        stops_filter     SMALLINT,
        max_price        NUMERIC(10,2),
        travel_class     SMALLINT,
        currency         CHAR(3) NOT NULL DEFAULT 'USD',
        gl               TEXT,
        hl               TEXT,
        created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
        CONSTRAINT search_configs_params_uniq UNIQUE NULLS NOT DISTINCT (
            query, trip_type, adults, children, infants_in_seat, infants_on_lap,
            stops_filter, max_price, travel_class, currency, gl, hl
        )
    )
    """,

    # --- One row per API call ---------------------------------------------
    """
    CREATE TABLE IF NOT EXISTS searches (
        id              BIGSERIAL PRIMARY KEY,
        serpapi_id      TEXT UNIQUE,
        config_id       INT NOT NULL REFERENCES search_configs(id),
        departure_code  CHAR(3) NOT NULL REFERENCES airports(code),
        searched_at     TIMESTAMPTZ NOT NULL,
        raw_format      TEXT CHECK (raw_format IN ('json', 'markdown')),
        raw_payload     TEXT,
        inserted_at     TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,

    # --- What the 6-hourly cron runs: one row per (config, departure) -------
    # Starts empty. next_run_at is the only column the cron checks; it is
    # moved forward when a row is claimed, so a row never runs twice.
    """
    CREATE TABLE IF NOT EXISTS scheduled_searches (
        id                    SERIAL PRIMARY KEY,
        config_id             INT NOT NULL REFERENCES search_configs(id),
        departure_code        CHAR(3) NOT NULL REFERENCES airports(code),
        label                 TEXT,
        active                BOOLEAN NOT NULL DEFAULT true,
        run_every             INTERVAL NOT NULL DEFAULT '24 hours'
                              CHECK (run_every >= INTERVAL '6 hours'),  -- cron runs every 6h
        next_run_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
        last_run_at           TIMESTAMPTZ,
        last_status           TEXT CHECK (last_status IN ('ok', 'error')),
        last_error            TEXT,
        consecutive_failures  INT NOT NULL DEFAULT 0,
        created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
        CONSTRAINT scheduled_searches_uniq UNIQUE (config_id, departure_code)
    )
    """,

    # --- One row per deal per search ---------------------------------------
    """
    CREATE TABLE IF NOT EXISTS deal_observations (
        id                   BIGSERIAL PRIMARY KEY,
        search_id            BIGINT NOT NULL REFERENCES searches(id) ON DELETE CASCADE,
        config_id            INT NOT NULL REFERENCES search_configs(id),
        departure_code       CHAR(3) NOT NULL REFERENCES airports(code),
        destination_id       TEXT NOT NULL REFERENCES destinations(destination_id),
        arrival_code         CHAR(3) REFERENCES airports(code),
        outbound_date        DATE NOT NULL,
        return_date          DATE,
        trip_nights          INT GENERATED ALWAYS AS (return_date - outbound_date) STORED,
        price                NUMERIC(10,2) NOT NULL,
        average_price        NUMERIC(10,2),
        discount_pct         SMALLINT,
        currency             CHAR(3) NOT NULL,
        flight_duration_min  INT,
        stops                SMALLINT,
        airline_code         VARCHAR(3) REFERENCES airlines(code),
        flight_link          TEXT,
        serpapi_flight_link  TEXT,
        observed_at          TIMESTAMPTZ NOT NULL,
        CONSTRAINT deal_observations_uniq UNIQUE NULLS NOT DISTINCT (
            search_id, destination_id, outbound_date, return_date
        )
    )
    """,

    # --- Indexes -------------------------------------------------------------
    "CREATE INDEX IF NOT EXISTS airports_city_kgmid_idx ON airports (city_kgmid)",
    "CREATE INDEX IF NOT EXISTS scheduled_searches_due_idx ON scheduled_searches (next_run_at) WHERE active",
    "CREATE INDEX IF NOT EXISTS searches_config_dep_time_idx ON searches (config_id, departure_code, searched_at DESC)",
    "CREATE INDEX IF NOT EXISTS deals_search_id_idx ON deal_observations (search_id)",
    "CREATE INDEX IF NOT EXISTS deals_dep_observed_idx ON deal_observations (departure_code, observed_at DESC)",
    "CREATE INDEX IF NOT EXISTS deals_dest_outbound_idx ON deal_observations (destination_id, outbound_date)",
    "CREATE INDEX IF NOT EXISTS deals_price_idx ON deal_observations (price)",
    """
    CREATE INDEX IF NOT EXISTS deals_current_idx ON deal_observations
        (config_id, departure_code, destination_id, outbound_date, return_date, observed_at DESC)
    """,

    # --- Errors and warnings from the Worker ---------------------------------
    """
    CREATE TABLE IF NOT EXISTS error_log (
        id              BIGSERIAL PRIMARY KEY,
        occurred_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
        level           TEXT NOT NULL CHECK (level IN ('error', 'warning')),
        route           TEXT,
        stage           TEXT,                -- fetch / save / request
        departure_code  TEXT,
        serpapi_id      TEXT,
        error_type      TEXT,                -- exception class name
        message         TEXT NOT NULL,
        details         JSONB,               -- traceback, skipped deals, ...
        request_url     TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS error_log_occurred_idx ON error_log (occurred_at DESC)",

    # --- Latest observation per route + search config, discounted only -----
    # SerpAPI leaves discount_percentage out when the price isn't below the
    # usual one, so a NULL discount_pct means "not actually a deal". The filter
    # runs after picking the latest observation: a route whose newest price
    # lost its discount drops out, rather than showing an older, stale price.
    """
    CREATE OR REPLACE VIEW current_deals AS
    SELECT *
    FROM (
        SELECT DISTINCT ON (config_id, departure_code, destination_id, outbound_date, return_date) *
        FROM deal_observations
        ORDER BY config_id, departure_code, destination_id, outbound_date, return_date, observed_at DESC
    ) latest
    WHERE discount_pct IS NOT NULL
    """,
]

# Arbitrary constant: serializes concurrent schema setup across requests.
SCHEMA_LOCK_KEY = 72_416_001

# Per-isolate cache so DDL runs once per Worker isolate, not on every request.
_schema_ready = False


# ---------------------------------------------------------------------------
# Migrations: changes to tables that already exist on Neon.
#
# SCHEMA_STATEMENTS above only create what's missing (IF NOT EXISTS), so they
# can't add a column to an existing table. Each migration runs exactly once,
# in order, recorded in schema_migrations. Never edit a migration that has
# been deployed; add a new one instead.
# ---------------------------------------------------------------------------
MIGRATIONS = [
    (1, "route searches (engine=google_flights)", [
        # search_configs: one table for both engines
        "ALTER TABLE search_configs ADD COLUMN IF NOT EXISTS engine TEXT NOT NULL DEFAULT 'google_flights_deals'",
        "ALTER TABLE search_configs ADD COLUMN IF NOT EXISTS outbound_date DATE",
        "ALTER TABLE search_configs ADD COLUMN IF NOT EXISTS return_date DATE",
        "ALTER TABLE search_configs ADD COLUMN IF NOT EXISTS sort_by SMALLINT",
        "ALTER TABLE search_configs ADD COLUMN IF NOT EXISTS deep_search BOOLEAN NOT NULL DEFAULT false",
        """
        ALTER TABLE search_configs ADD CONSTRAINT search_configs_engine_chk CHECK (
            engine IN ('google_flights_deals', 'google_flights')
            AND (engine <> 'google_flights' OR outbound_date IS NOT NULL)
            AND (return_date IS NULL OR return_date >= outbound_date)
        )
        """,
        "ALTER TABLE search_configs DROP CONSTRAINT IF EXISTS search_configs_params_uniq",
        """
        ALTER TABLE search_configs ADD CONSTRAINT search_configs_params_uniq_v2
        UNIQUE NULLS NOT DISTINCT (
            engine, query, trip_type, adults, children, infants_in_seat, infants_on_lap,
            stops_filter, max_price, travel_class, currency, gl, hl,
            outbound_date, return_date, sort_by, deep_search
        )
        """,

        # scheduled_searches: a route schedule also has an arrival airport
        "ALTER TABLE scheduled_searches ADD COLUMN IF NOT EXISTS arrival_code CHAR(3) REFERENCES airports(code)",
        "ALTER TABLE scheduled_searches DROP CONSTRAINT IF EXISTS scheduled_searches_uniq",
        """
        ALTER TABLE scheduled_searches ADD CONSTRAINT scheduled_searches_uniq_v2
        UNIQUE NULLS NOT DISTINCT (config_id, departure_code, arrival_code)
        """,

        # searches: which engine, and the arrival airport for routes
        "ALTER TABLE searches ADD COLUMN IF NOT EXISTS engine TEXT NOT NULL DEFAULT 'google_flights_deals'",
        "ALTER TABLE searches ADD COLUMN IF NOT EXISTS arrival_code CHAR(3) REFERENCES airports(code)",
        "CREATE INDEX IF NOT EXISTS searches_route_idx ON searches (config_id, departure_code, arrival_code, searched_at DESC) WHERE engine = 'google_flights'",

        "ALTER TABLE airports ADD COLUMN IF NOT EXISTS country_code CHAR(2)",

        # One row per itinerary in a route response (best_flights + other_flights)
        """
        CREATE TABLE IF NOT EXISTS route_itineraries (
            id                  BIGSERIAL PRIMARY KEY,
            search_id           BIGINT NOT NULL REFERENCES searches(id) ON DELETE CASCADE,
            config_id           INT NOT NULL REFERENCES search_configs(id),
            departure_code      CHAR(3) NOT NULL REFERENCES airports(code),
            arrival_code        CHAR(3) NOT NULL REFERENCES airports(code),
            outbound_date       DATE NOT NULL,
            return_date         DATE,
            category            TEXT NOT NULL CHECK (category IN ('best', 'other')),
            rank                SMALLINT NOT NULL,          -- position Google listed it in
            itinerary_key       TEXT NOT NULL,              -- e.g. 'UA2670-UA1804'
            price               NUMERIC(10,2),              -- whole trip; NULL if missing
            currency            CHAR(3) NOT NULL,
            trip_type           TEXT,                       -- 'Round trip' / 'One way'
            stops               SMALLINT NOT NULL,          -- number of flights - 1
            total_duration_min  INT,
            departs_at          TIMESTAMP,                  -- local airport time
            arrives_at          TIMESTAMP,
            carbon_g            INT,
            carbon_typical_g    INT,
            carbon_diff_pct     SMALLINT,
            observed_at         TIMESTAMPTZ NOT NULL,
            CONSTRAINT route_itineraries_uniq UNIQUE (search_id, itinerary_key)
        )
        """,
        "CREATE INDEX IF NOT EXISTS route_itineraries_route_idx ON route_itineraries (departure_code, arrival_code, outbound_date, observed_at DESC)",
        "CREATE INDEX IF NOT EXISTS route_itineraries_key_idx ON route_itineraries (itinerary_key, observed_at DESC)",

        # One row per flight within an itinerary
        """
        CREATE TABLE IF NOT EXISTS itinerary_legs (
            itinerary_id        BIGINT NOT NULL REFERENCES route_itineraries(id) ON DELETE CASCADE,
            leg_no              SMALLINT NOT NULL,
            departure_code      CHAR(3) NOT NULL REFERENCES airports(code),
            arrival_code        CHAR(3) NOT NULL REFERENCES airports(code),
            departs_at          TIMESTAMP NOT NULL,         -- local airport time
            arrives_at          TIMESTAMP NOT NULL,
            duration_min        INT,
            airline_code        VARCHAR(3) REFERENCES airlines(code),
            flight_number       TEXT,
            airplane            TEXT,
            travel_class        TEXT,
            legroom             TEXT,
            often_delayed       BOOLEAN NOT NULL DEFAULT false,
            layover_after_min   INT,                        -- NULL on the last flight
            overnight_layover   BOOLEAN NOT NULL DEFAULT false,
            extensions          TEXT[],
            PRIMARY KEY (itinerary_id, leg_no)
        )
        """,

        # Google's view of the price for this route + dates, one per search
        """
        CREATE TABLE IF NOT EXISTS route_price_insights (
            search_id       BIGINT PRIMARY KEY REFERENCES searches(id) ON DELETE CASCADE,
            lowest_price    NUMERIC(10,2),
            price_level     TEXT,                           -- 'low' / 'typical' / 'high'
            typical_low     NUMERIC(10,2),
            typical_high    NUMERIC(10,2),
            price_history   JSONB                           -- [[unix_ts, price], ...]
        )
        """,

        # Latest search per (config, route): cheapest itinerary + Google's view.
        # Unlike current_deals this keeps every route; filter on is_good_fare.
        """
        CREATE OR REPLACE VIEW current_route_fares AS
        WITH latest AS (
            SELECT DISTINCT ON (config_id, departure_code, arrival_code)
                   id AS search_id, config_id, departure_code, arrival_code, searched_at
            FROM searches
            WHERE engine = 'google_flights'
            ORDER BY config_id, departure_code, arrival_code, searched_at DESC, id DESC
        ),
        cheapest AS (
            SELECT DISTINCT ON (i.search_id) i.*
            FROM route_itineraries i
            JOIN latest l ON l.search_id = i.search_id
            WHERE i.price IS NOT NULL
            ORDER BY i.search_id, i.price, i.category, i.rank
        )
        SELECT l.config_id, l.departure_code, l.arrival_code,
               c.outbound_date, c.return_date, c.adults, c.children, c.travel_class,
               l.search_id, l.searched_at,
               ch.price AS cheapest_price, ch.currency, ch.itinerary_key, ch.stops,
               ch.total_duration_min, ch.departs_at, ch.category,
               p.lowest_price, p.price_level, p.typical_low, p.typical_high,
               COALESCE(p.price_level = 'low' OR ch.price < p.typical_low, false) AS is_good_fare
        FROM latest l
        JOIN search_configs c ON c.id = l.config_id
        LEFT JOIN cheapest ch ON ch.search_id = l.search_id
        LEFT JOIN route_price_insights p ON p.search_id = l.search_id
        """,
    ]),
]


async def ensure_schema(conn):
    global _schema_ready
    if _schema_ready:
        return
    async with conn.transaction():
        # Two isolates running CREATE ... IF NOT EXISTS at once can still
        # collide; the advisory lock makes them take turns.
        await conn.execute("SELECT pg_advisory_xact_lock($1)", SCHEMA_LOCK_KEY)
        for stmt in SCHEMA_STATEMENTS:
            await conn.execute(stmt)
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
                version     INT PRIMARY KEY,
                name        TEXT NOT NULL,
                applied_at  TIMESTAMPTZ NOT NULL DEFAULT now()
            )
            """
        )
        applied = {r["version"] for r in await conn.fetch("SELECT version FROM schema_migrations")}
        for version, name, statements in MIGRATIONS:
            if version in applied:
                continue
            for stmt in statements:
                await conn.execute(stmt)
            await conn.execute(
                "INSERT INTO schema_migrations (version, name) VALUES ($1, $2)", version, name)
    _schema_ready = True


async def list_schema_objects(conn):
    rows = await conn.fetch(
        """
        SELECT table_name, table_type
        FROM information_schema.tables
        WHERE table_schema = 'public'
          AND table_name IN ('airports','airlines','destinations','search_configs',
                             'searches','deal_observations','current_deals',
                             'error_log','scheduled_searches','schema_migrations',
                             'route_itineraries','itinerary_legs',
                             'route_price_insights','current_route_fares')
        ORDER BY table_name
        """
    )
    return [dict(r) for r in rows]


# ---------------------------------------------------------------------------
# Saving a google_flights_deals response
#
# Response shape (https://serpapi.com/google-flights-deals-api):
#   search_metadata        {id, status, processed_at, ...}
#   departure_informations {airport_code, airport_name, city, city_id, country,
#                           gps_coordinates: {latitude, longitude}}
#   deals[]                {destination_id, name, country, description, highlights,
#                           thumbnail, outbound_date, return_date, departure_airport_code,
#                           arrival_airport_code, price, average_price,
#                           discount_percentage, flight_duration, stops, airline,
#                           airline_code, flight_link, serpapi_flight_link}
#
# Note: the docs page shows start_date/end_date, but real responses use
# outbound_date/return_date. Both are accepted.
# ---------------------------------------------------------------------------

def _airport_code(value):
    """Uppercased 3-letter code, or None (e.g. for a /m/ kgmid departure_id)."""
    if isinstance(value, str) and len(value.strip()) == 3:
        return value.strip().upper()
    return None


def _decimal(value):
    return None if value is None else Decimal(str(value))


def _int(value):
    try:
        return None if value is None else int(round(float(value)))
    except (TypeError, ValueError):
        return None


def _date(value):
    try:
        return date.fromisoformat(value) if value else None
    except (TypeError, ValueError):
        return None


def _searched_at(metadata):
    """search_metadata.processed_at ("2026-11-30 12:00:00 UTC"), else now."""
    raw = (metadata or {}).get("processed_at") or (metadata or {}).get("created_at")
    if raw:
        try:
            return datetime.strptime(raw, "%Y-%m-%d %H:%M:%S UTC").replace(tzinfo=timezone.utc)
        except ValueError:
            pass
    return datetime.now(timezone.utc)


async def upsert_search_config(conn, query):
    """Row id in search_configs for this query's settings (created if new).

    Works for both engines: query.config_key() fills every column, with None
    (or false) for the ones the other engine uses.
    """
    k = query.config_key()
    return await conn.fetchval(
        """
        INSERT INTO search_configs (engine, query, trip_type, adults, children,
            infants_in_seat, infants_on_lap, stops_filter, max_price, travel_class,
            currency, gl, hl, outbound_date, return_date, sort_by, deep_search)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
        ON CONFLICT ON CONSTRAINT search_configs_params_uniq_v2
            DO UPDATE SET engine = EXCLUDED.engine   -- no-op so RETURNING gives the id
        RETURNING id
        """,
        k["engine"], k["query"], k["trip_type"], k["adults"], k["children"],
        k["infants_in_seat"], k["infants_on_lap"], k["stops_filter"], _decimal(k["max_price"]),
        k["travel_class"], k["currency"], k["gl"], k["hl"],
        k["outbound_date"], k["return_date"], k["sort_by"], k["deep_search"],
    )


async def save_deals_response(conn, query, data):
    """Write one SerpAPI response to the database in a single transaction.

    Fills airports, airlines, destinations, search_configs, searches and
    deal_observations. Safe to call twice with the same response: the search
    is matched on serpapi_id and deals on deal_observations_uniq.
    """
    metadata = data.get("search_metadata") or {}
    info = data.get("departure_informations") or {}
    deals = data.get("deals") or []
    searched_at = _searched_at(metadata)

    departure_code = _airport_code(info.get("airport_code")) or _airport_code(query.departure_id)
    if departure_code is None and deals:
        departure_code = _airport_code(deals[0].get("departure_airport_code"))
    if departure_code is None:
        raise ValueError("could not tell the departure airport code from the response")

    # Build the rows first so the transaction stays short.
    airport_codes, airlines, destinations, deal_rows = set(), {}, {}, []
    skipped = []  # one entry per deal that couldn't be saved, with the reason
    for d in deals:
        dest_id = d.get("destination_id")
        outbound = _date(d.get("outbound_date") or d.get("start_date"))
        price = _decimal(d.get("price"))
        missing = [name for name, v in (("destination_id", dest_id),
                                        ("outbound_date", outbound),
                                        ("price", price)) if v in (None, "")]
        if missing:
            skipped.append({"destination_id": dest_id, "missing": missing,
                            "fields_present": sorted(d)})
            continue

        dep = _airport_code(d.get("departure_airport_code")) or departure_code
        arr = _airport_code(d.get("arrival_airport_code"))
        airline_code = (d.get("airline_code") or "").strip().upper()
        airline_code = airline_code if 0 < len(airline_code) <= 3 else None  # VARCHAR(3)
        airport_codes.update(c for c in (dep, arr) if c)
        if airline_code:
            airlines[airline_code] = d.get("airline") or airline_code
        destinations[dest_id] = (
            dest_id, d.get("name") or dest_id, d.get("country"),
            d.get("description"), d.get("highlights"), d.get("thumbnail"),
        )
        deal_rows.append([
            dep, dest_id, arr, outbound, _date(d.get("return_date") or d.get("end_date")), price,
            _decimal(d.get("average_price")), _int(d.get("discount_percentage")),
            query.currency, _int(d.get("flight_duration")), _int(d.get("stops")),
            airline_code, d.get("flight_link"), d.get("serpapi_flight_link"),
        ])

    gps = info.get("gps_coordinates") or {}

    async with conn.transaction():
        # Departure airport with full details; keep existing values where the
        # response has none.
        await conn.execute(
            """
            INSERT INTO airports (code, name, city, city_kgmid, country, lat, lng)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT (code) DO UPDATE SET
                name       = COALESCE(EXCLUDED.name, airports.name),
                city       = COALESCE(EXCLUDED.city, airports.city),
                city_kgmid = COALESCE(EXCLUDED.city_kgmid, airports.city_kgmid),
                country    = COALESCE(EXCLUDED.country, airports.country),
                lat        = COALESCE(EXCLUDED.lat, airports.lat),
                lng        = COALESCE(EXCLUDED.lng, airports.lng)
            """,
            departure_code, info.get("airport_name"), info.get("city"), info.get("city_id"),
            info.get("country"), _decimal(gps.get("latitude")), _decimal(gps.get("longitude")),
        )

        # Other airports seen in deals: the response only gives their codes.
        others = sorted(airport_codes - {departure_code})
        if others:
            await conn.executemany(
                "INSERT INTO airports (code) VALUES ($1) ON CONFLICT (code) DO NOTHING",
                [(c,) for c in others],
            )

        if airlines:
            await conn.executemany(
                """
                INSERT INTO airlines (code, name) VALUES ($1, $2)
                ON CONFLICT (code) DO UPDATE SET name = EXCLUDED.name
                """,
                sorted(airlines.items()),
            )

        if destinations:
            await conn.executemany(
                """
                INSERT INTO destinations
                    (destination_id, name, country, description, highlights, thumbnail_url)
                VALUES ($1, $2, $3, $4, $5, $6)
                ON CONFLICT (destination_id) DO UPDATE SET
                    name          = EXCLUDED.name,
                    country       = COALESCE(EXCLUDED.country, destinations.country),
                    description   = COALESCE(EXCLUDED.description, destinations.description),
                    highlights    = COALESCE(EXCLUDED.highlights, destinations.highlights),
                    thumbnail_url = COALESCE(EXCLUDED.thumbnail_url, destinations.thumbnail_url),
                    updated_at    = now()
                """,
                list(destinations.values()),
            )

        config_id = await upsert_search_config(conn, query)

        # serpapi_id is unique; a repeated (e.g. cached) response reuses the row.
        search = await conn.fetchrow(
            """
            INSERT INTO searches (serpapi_id, config_id, departure_code, searched_at,
                                  raw_format, raw_payload)
            VALUES ($1, $2, $3, $4, 'json', $5)
            ON CONFLICT (serpapi_id) DO UPDATE SET serpapi_id = EXCLUDED.serpapi_id
            RETURNING id, (xmax = 0) AS inserted
            """,
            metadata.get("id"), config_id, departure_code, searched_at,
            json.dumps(data, default=str),
        )
        search_id = search["id"]

        if deal_rows:
            await conn.executemany(
                """
                INSERT INTO deal_observations (
                    search_id, config_id, departure_code, destination_id, arrival_code,
                    outbound_date, return_date, price, average_price, discount_pct,
                    currency, flight_duration_min, stops, airline_code, flight_link,
                    serpapi_flight_link, observed_at)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14,
                        $15, $16, $17)
                ON CONFLICT ON CONSTRAINT deal_observations_uniq DO NOTHING
                """,
                [[search_id, config_id, *row, searched_at] for row in deal_rows],
            )

    return {
        "search_id": search_id,
        "config_id": config_id,
        "serpapi_id": metadata.get("id"),
        "new_search": search["inserted"],
        "deals_received": len(deals),
        "deals_saved": len(deal_rows) if search["inserted"] else 0,
        "deals_skipped": len(skipped),
        "skipped": skipped,
    }


# ---------------------------------------------------------------------------
# Saving a google_flights (route) response
#
# Response shape (https://serpapi.com/google-flights-api):
#   search_metadata   {id, status, processed_at, ...}
#   best_flights[] / other_flights[]  itineraries:
#       flights[]     {departure_airport {name, id, time}, arrival_airport {...},
#                      duration, airplane, airline, travel_class, flight_number,
#                      legroom, extensions[], often_delayed_by_over_30_min}
#       layovers[]    {duration, name, id, overnight}   (one per connection)
#       total_duration, carbon_emissions {this_flight, typical_for_this_route,
#       difference_percent}, price, type, departure_token, booking_token
#   price_insights    {lowest_price, price_level, typical_price_range [lo, hi],
#                      price_history [[unix_ts, price], ...]}
#   airports[]        {departure: [{airport {id, name}, city, country, country_code}],
#                      arrival: [...]}
# Times are local to each airport ("2027-03-07 07:00"), so they're stored
# as TIMESTAMP without a time zone.
# ---------------------------------------------------------------------------

def _local_time(value):
    try:
        return datetime.strptime(value.strip(), "%Y-%m-%d %H:%M") if value else None
    except (AttributeError, ValueError):
        return None


def _airline_from_flight_number(flight_number):
    """'UA 2670' -> 'UA' (VARCHAR(3)), else None."""
    if not isinstance(flight_number, str) or not flight_number.strip():
        return None
    code = flight_number.strip().split()[0].upper()
    return code if 0 < len(code) <= 3 and code.isalnum() else None


def _parse_itinerary(it):
    """One best_flights/other_flights entry -> (itinerary fields, legs) or a skip reason."""
    flights = it.get("flights") or []
    if not flights:
        return None, "no flights"
    layovers = it.get("layovers") or []

    legs = []
    for n, f in enumerate(flights):
        dep = f.get("departure_airport") or {}
        arr = f.get("arrival_airport") or {}
        dep_code, arr_code = _airport_code(dep.get("id")), _airport_code(arr.get("id"))
        departs, arrives = _local_time(dep.get("time")), _local_time(arr.get("time"))
        if not (dep_code and arr_code and departs and arrives):
            return None, f"flight {n + 1} is missing an airport code or time"
        layover = layovers[n] if n < len(layovers) and n < len(flights) - 1 else {}
        legs.append({
            "leg_no": n + 1,
            "departure_code": dep_code, "departure_name": dep.get("name"),
            "arrival_code": arr_code, "arrival_name": arr.get("name"),
            "departs_at": departs, "arrives_at": arrives,
            "duration_min": _int(f.get("duration")),
            "airline_code": _airline_from_flight_number(f.get("flight_number")),
            "airline_name": f.get("airline"),
            "flight_number": f.get("flight_number"),
            "airplane": f.get("airplane"),
            "travel_class": f.get("travel_class"),
            "legroom": f.get("legroom"),
            "often_delayed": bool(f.get("often_delayed_by_over_30_min")),
            "layover_after_min": _int(layover.get("duration")) if layover else None,
            "overnight_layover": bool(layover.get("overnight")) if layover else False,
            "extensions": [str(x) for x in (f.get("extensions") or [])],
        })

    key = "-".join(
        (leg["flight_number"] or f"{leg['departure_code']}{leg['departs_at']:%Y%m%d%H%M}").replace(" ", "")
        for leg in legs
    )
    carbon = it.get("carbon_emissions") or {}
    return {
        "itinerary_key": key,
        "price": _decimal(it.get("price")),
        "trip_type": it.get("type"),
        "stops": len(legs) - 1,
        "total_duration_min": _int(it.get("total_duration")),
        "departs_at": legs[0]["departs_at"],
        "arrives_at": legs[-1]["arrives_at"],
        "carbon_g": _int(carbon.get("this_flight")),
        "carbon_typical_g": _int(carbon.get("typical_for_this_route")),
        "carbon_diff_pct": _int(carbon.get("difference_percent")),
        "legs": legs,
    }, None


async def save_route_response(conn, query, data):
    """Write one google_flights response to the database in a single transaction.

    Fills airports, airlines, search_configs, searches, route_itineraries,
    itinerary_legs and route_price_insights. Safe to call twice with the same
    response: the search is matched on serpapi_id.
    """
    metadata = data.get("search_metadata") or {}
    searched_at = _searched_at(metadata)
    departure_code = _airport_code(query.departure_id)
    arrival_code = _airport_code(query.arrival_id)
    if not departure_code or not arrival_code:
        raise ValueError("route searches need 3-letter departure and arrival airport codes")

    # --- parse everything before opening the transaction -------------------
    itineraries, skipped, seen = [], [], set()
    received = 0
    for category, list_key in (("best", "best_flights"), ("other", "other_flights")):
        for rank, it in enumerate(data.get(list_key) or [], start=1):
            received += 1
            parsed, reason = _parse_itinerary(it)
            if parsed is None:
                skipped.append({"category": category, "rank": rank, "reason": reason})
                continue
            if parsed["itinerary_key"] in seen:      # same itinerary listed twice
                continue
            seen.add(parsed["itinerary_key"])
            if parsed["price"] is None:
                skipped.append({"category": category, "rank": rank,
                                "itinerary_key": parsed["itinerary_key"],
                                "reason": "no price (saved with an empty price)"})
            itineraries.append({**parsed, "category": category, "rank": rank})

    # Airports: full details from the `airports` block, names from flights.
    airport_info = {}
    for group in data.get("airports") or []:
        for side in ("departure", "arrival"):
            for a in group.get(side) or []:
                code = _airport_code((a.get("airport") or {}).get("id"))
                if code:
                    airport_info[code] = (code, (a.get("airport") or {}).get("name"),
                                          a.get("city"), a.get("country"),
                                          (a.get("country_code") or None))
    airport_names = {departure_code: None, arrival_code: None}
    airlines = {}
    for it in itineraries:
        for leg in it["legs"]:
            for code, name in ((leg["departure_code"], leg["departure_name"]),
                               (leg["arrival_code"], leg["arrival_name"])):
                airport_names[code] = airport_names.get(code) or name
            if leg["airline_code"]:
                airlines[leg["airline_code"]] = leg["airline_name"] or leg["airline_code"]

    insights = data.get("price_insights") or {}
    typical = insights.get("typical_price_range") or []

    async with conn.transaction():
        # Every airport referenced below must exist first (foreign keys).
        await conn.executemany(
            """
            INSERT INTO airports (code, name) VALUES ($1, $2)
            ON CONFLICT (code) DO UPDATE SET name = COALESCE(airports.name, EXCLUDED.name)
            """,
            sorted(airport_names.items()),
        )
        if airport_info:
            await conn.executemany(
                """
                INSERT INTO airports (code, name, city, country, country_code)
                VALUES ($1, $2, $3, $4, $5)
                ON CONFLICT (code) DO UPDATE SET
                    name         = COALESCE(EXCLUDED.name, airports.name),
                    city         = COALESCE(airports.city, EXCLUDED.city),
                    country      = COALESCE(airports.country, EXCLUDED.country),
                    country_code = COALESCE(EXCLUDED.country_code, airports.country_code)
                """,
                [airport_info[c] for c in sorted(airport_info)],
            )
        if airlines:
            await conn.executemany(
                """
                INSERT INTO airlines (code, name) VALUES ($1, $2)
                ON CONFLICT (code) DO UPDATE SET name = EXCLUDED.name
                """,
                sorted(airlines.items()),
            )

        config_id = await upsert_search_config(conn, query)

        search = await conn.fetchrow(
            """
            INSERT INTO searches (serpapi_id, config_id, engine, departure_code, arrival_code,
                                  searched_at, raw_format, raw_payload)
            VALUES ($1, $2, 'google_flights', $3, $4, $5, 'json', $6)
            ON CONFLICT (serpapi_id) DO UPDATE SET serpapi_id = EXCLUDED.serpapi_id
            RETURNING id, (xmax = 0) AS inserted
            """,
            metadata.get("id"), config_id, departure_code, arrival_code, searched_at,
            json.dumps(data, default=str),
        )
        search_id = search["id"]

        saved = 0
        if search["inserted"]:
            for it in itineraries:
                itinerary_id = await conn.fetchval(
                    """
                    INSERT INTO route_itineraries (
                        search_id, config_id, departure_code, arrival_code, outbound_date,
                        return_date, category, rank, itinerary_key, price, currency,
                        trip_type, stops, total_duration_min, departs_at, arrives_at,
                        carbon_g, carbon_typical_g, carbon_diff_pct, observed_at)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14,
                            $15, $16, $17, $18, $19, $20)
                    ON CONFLICT ON CONSTRAINT route_itineraries_uniq DO NOTHING
                    RETURNING id
                    """,
                    search_id, config_id, departure_code, arrival_code, query.outbound_date,
                    query.return_date, it["category"], it["rank"], it["itinerary_key"],
                    it["price"], query.currency, it["trip_type"], it["stops"],
                    it["total_duration_min"], it["departs_at"], it["arrives_at"],
                    it["carbon_g"], it["carbon_typical_g"], it["carbon_diff_pct"], searched_at,
                )
                if itinerary_id is None:
                    continue
                saved += 1
                await conn.executemany(
                    """
                    INSERT INTO itinerary_legs (
                        itinerary_id, leg_no, departure_code, arrival_code, departs_at,
                        arrives_at, duration_min, airline_code, flight_number, airplane,
                        travel_class, legroom, often_delayed, layover_after_min,
                        overnight_layover, extensions)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14,
                            $15, $16)
                    """,
                    [(itinerary_id, l["leg_no"], l["departure_code"], l["arrival_code"],
                      l["departs_at"], l["arrives_at"], l["duration_min"], l["airline_code"],
                      l["flight_number"], l["airplane"], l["travel_class"], l["legroom"],
                      l["often_delayed"], l["layover_after_min"], l["overnight_layover"],
                      l["extensions"]) for l in it["legs"]],
                )

            if insights:
                await conn.execute(
                    """
                    INSERT INTO route_price_insights
                        (search_id, lowest_price, price_level, typical_low, typical_high,
                         price_history)
                    VALUES ($1, $2, $3, $4, $5, $6::jsonb)
                    ON CONFLICT (search_id) DO NOTHING
                    """,
                    search_id, _decimal(insights.get("lowest_price")), insights.get("price_level"),
                    _decimal(typical[0]) if typical else None,
                    _decimal(typical[-1]) if typical else None,
                    json.dumps(insights.get("price_history")) if insights.get("price_history") is not None else None,
                )

    return {
        "search_id": search_id,
        "config_id": config_id,
        "serpapi_id": metadata.get("id"),
        "new_search": search["inserted"],
        "itineraries_received": received,
        "itineraries_saved": saved,
        "cheapest_price": min((float(it["price"]) for it in itineraries if it["price"] is not None),
                              default=None),
        "price_level": insights.get("price_level"),
        "typical_price_range": typical or None,
        "skipped": skipped,
    }


async def list_current_route_fares(conn, good_only=False):
    """Rows of the current_route_fares view, best fares first."""
    rows = await conn.fetch(
        """
        SELECT * FROM current_route_fares
        WHERE NOT $1::boolean OR is_good_fare
        ORDER BY is_good_fare DESC, outbound_date, cheapest_price NULLS LAST
        """,
        good_only,
    )
    return [dict(r) for r in rows]


async def connect_db(env):
    hd = env.HYPERDRIVE
    return await asyncpg.connect(
        host=hd.host,
        port=int(hd.port),
        user=hd.user,
        password=hd.password,
        database=hd.database,
        ssl=False,  # Hyperdrive handles TLS to Neon
    )


async def log_event(conn, level, message, *, route=None, stage=None,
                    departure_code=None, serpapi_id=None, error_type=None,
                    details=None, request_url=None):
    """Write a row to error_log. Never raises.

    The event is also printed, so it reaches Workers Logs / `wrangler tail`
    even when the database write itself fails.
    """
    event = {"level": level, "message": message, "route": route, "stage": stage,
             "departure_code": departure_code, "serpapi_id": serpapi_id,
             "error_type": error_type, "details": details, "request_url": request_url}
    print(json.dumps(event, default=str))
    if conn is None:
        return
    try:
        await conn.execute(
            """
            INSERT INTO error_log (level, route, stage, departure_code, serpapi_id,
                                   error_type, message, details, request_url)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9)
            """,
            level, route, stage, departure_code, serpapi_id, error_type,
            str(message)[:5000],
            json.dumps(details, default=str) if details is not None else None,
            request_url,
        )
    except Exception as e:
        print(json.dumps({"level": "error", "message": f"could not write error_log: {e}"}))


async def log_exception(conn, exc, **context):
    """log_event for a caught exception, with its traceback."""
    await log_event(
        conn, "error", str(exc) or type(exc).__name__,
        error_type=type(exc).__name__,
        details={"traceback": "".join(traceback.format_exception(exc))[-8000:]},
        **context,
    )


async def log_exception_new_conn(env, exc, **context):
    """For failures where no usable connection exists: open one just to log."""
    conn = None
    try:
        conn = await connect_db(env)
        await ensure_schema(conn)
    except Exception as e:
        print(json.dumps({"level": "error", "message": f"no database for logging: {e}"}))
        conn = None
    try:
        await log_exception(conn, exc, **context)
    finally:
        if conn is not None:
            await conn.close()


async def list_errors(conn, url):
    """Recent error_log rows: /errors?limit=50&level=error|warning"""
    qs = {k: v[-1] for k, v in parse_qs(urlparse(url).query).items()}
    try:
        limit = min(max(int(qs.get("limit", 50)), 1), 500)
    except ValueError:
        raise ValueError("limit must be a number") from None
    level = qs.get("level")
    if level not in (None, "error", "warning"):
        raise ValueError("level must be error or warning")

    rows = await conn.fetch(
        """
        SELECT id, occurred_at, level, route, stage, departure_code, serpapi_id,
               error_type, message, details, request_url
        FROM error_log
        WHERE $1::text IS NULL OR level = $1
        ORDER BY occurred_at DESC, id DESC
        LIMIT $2
        """,
        level, limit,
    )
    out = []
    for r in rows:
        row = dict(r)
        if isinstance(row["details"], str):
            row["details"] = json.loads(row["details"])
        out.append(row)
    return out

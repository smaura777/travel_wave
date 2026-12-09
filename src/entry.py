from workers import Response, WorkerEntrypoint
from urllib.parse import urlparse, parse_qs
from datetime import date, datetime, timezone
from decimal import Decimal
import json
import traceback
import asyncpg

from serpapi_module import DealsSearchError, FlightDealsClient, FlightDealsQuery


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
    _schema_ready = True


async def list_schema_objects(conn):
    rows = await conn.fetch(
        """
        SELECT table_name, table_type
        FROM information_schema.tables
        WHERE table_schema = 'public'
          AND table_name IN ('airports','airlines','destinations','search_configs',
                             'searches','deal_observations','current_deals',
                             'error_log')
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
    """Row id in search_configs for this query's settings (created if new)."""
    k = query.config_key()
    return await conn.fetchval(
        """
        INSERT INTO search_configs (query, trip_type, adults, children, infants_in_seat,
            infants_on_lap, stops_filter, max_price, travel_class, currency, gl, hl)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
        ON CONFLICT ON CONSTRAINT search_configs_params_uniq
            DO UPDATE SET query = EXCLUDED.query     -- no-op so RETURNING gives the id
        RETURNING id
        """,
        k["query"], k["trip_type"], k["adults"], k["children"], k["infants_in_seat"],
        k["infants_on_lap"], k["stops_filter"], _decimal(k["max_price"]),
        k["travel_class"], k["currency"], k["gl"], k["hl"],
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


def json_response(data, status=200):
    return Response(
        json.dumps(data, default=str),
        status=status,
        headers={"Content-Type": "application/json"},
    )


# Query-string parameters accepted by /fetch_deals, with their converters.
DEAL_PARAM_TYPES = {
    "query": str,
    "adults": int,
    "children": int,
    "infants_in_seat": int,
    "infants_on_lap": int,
    "stops": int,
    "max_price": lambda v: int(v) if v.isdigit() else float(v),
    "trip_type": int,
    "travel_class": int,
    "currency": str,
    "gl": str,
    "hl": str,
    "no_cache": lambda v: v.lower() in ("1", "true", "yes"),
}


def parse_deal_request(url):
    """Build (query, departure_ids) from the request's query string.

    departure_id may be a single code or a comma-separated list (JFK,EWR,LGA).
    Raises ValueError with a message suitable for a 400 response.
    """
    qs = {k: v[-1] for k, v in parse_qs(urlparse(url).query).items()}

    departure_ids = [c.strip() for c in qs.pop("departure_id", "").split(",") if c.strip()]
    if not departure_ids:
        raise ValueError("departure_id is required, e.g. ?departure_id=JFK or JFK,EWR")

    unknown = set(qs) - set(DEAL_PARAM_TYPES)
    if unknown:
        raise ValueError(f"unknown parameters: {', '.join(sorted(unknown))}")

    kwargs = {}
    for name, value in qs.items():
        try:
            kwargs[name] = DEAL_PARAM_TYPES[name](value)
        except ValueError:
            raise ValueError(f"invalid value for {name}: {value!r}") from None

    return FlightDealsQuery(departure_id=departure_ids[0], **kwargs), departure_ids


async def handle_fetch_deals(request, env):
    """Fetch deals for each departure airport, then save every response.

    SerpAPI is called before the database connection opens, so the connection
    isn't held during the slow HTTP calls. Each airport is saved in its own
    transaction: one failure doesn't undo the others. Failures and skipped
    deals are written to error_log.
    """
    try:
        query, departure_ids = parse_deal_request(request.url)
    except ValueError as e:
        return json_response({"status": "error", "error": str(e)}, status=400)

    client = FlightDealsClient(api_key=env.SERPAPI_KEY)
    fetched = client.fetch_many(query.with_departure(c) for c in departure_ids)

    ctx = {"route": "/fetch_deals", "request_url": request.url}
    results = {}
    conn = await connect_db(env)
    try:
        await ensure_schema(conn)
        for code, r in fetched.items():
            if isinstance(r, DealsSearchError):
                results[code] = {"status": "error", "stage": "fetch",
                                 "error": str(r), "serpapi_status": r.status}
                await log_event(conn, "error", str(r), stage="fetch",
                                departure_code=code, error_type="DealsSearchError",
                                details={"serpapi_status": r.status}, **ctx)
                continue

            serpapi_id = (r.get("search_metadata") or {}).get("id")
            try:
                saved = await save_deals_response(conn, query.with_departure(code), r)
            except Exception as e:
                results[code] = {"status": "error", "stage": "save", "error": str(e)}
                await log_exception(conn, e, stage="save", departure_code=code,
                                    serpapi_id=serpapi_id, **ctx)
                continue

            results[code] = {"status": "ok", **saved}
            if saved["skipped"]:
                await log_event(
                    conn, "warning",
                    f"{saved['deals_skipped']} of {saved['deals_received']} deals skipped",
                    stage="save", departure_code=code, serpapi_id=serpapi_id,
                    details={"skipped": saved["skipped"][:20]}, **ctx,
                )
    finally:
        await conn.close()

    ok = sum(1 for r in results.values() if r["status"] == "ok")
    status = "ok" if ok == len(results) else ("partial" if ok else "error")
    return json_response(
        {"status": status, "results": results},
        status=200 if ok else 502,
    )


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


ROUTES_HELP = {
    "GET /": "database version (health check)",
    "GET /setup": "create the schema if needed and list its tables",
    "GET /fetch_deals?departure_id=JFK[,EWR,...]&query=...&adults=...":
        "fetch flight deals from SerpAPI and save them to the database",
    "GET /errors?limit=50&level=error|warning": "most recent rows from error_log",
}

# Routes handled inside the shared connection block below.
DB_ROUTES = {"/", "/setup", "/errors"}


class Default(WorkerEntrypoint):

    async def fetch(self, request):
        path = urlparse(request.url).path.rstrip("/") or "/"

        if request.method != "GET":
            return json_response(
                {"status": "error", "error": f"method {request.method} not allowed"},
                status=405,
            )

        # Calls SerpAPI first and opens its own connection afterwards.
        if path == "/fetch_deals":
            try:
                return await handle_fetch_deals(request, self.env)
            except Exception as e:
                await log_exception_new_conn(self.env, e, route=path, stage="request",
                                             request_url=request.url)
                return json_response({"status": "error", "error": str(e)}, status=500)

        if path not in DB_ROUTES:
            return json_response(
                {"status": "error", "error": f"no route for {path}", "routes": ROUTES_HELP},
                status=404,
            )

        try:
            conn = await connect_db(self.env)
        except Exception as e:
            await log_exception(None, e, route=path, stage="connect", request_url=request.url)
            return json_response({"status": "error", "error": str(e)}, status=500)

        try:
            await ensure_schema(conn)

            if path == "/setup":
                data = {"status": "ok", "objects": await list_schema_objects(conn)}
            elif path == "/errors":
                try:
                    data = {"status": "ok", "errors": await list_errors(conn, request.url)}
                except ValueError as e:
                    return json_response({"status": "error", "error": str(e)}, status=400)
            else:  # "/"
                version = await conn.fetchval("SELECT version()")
                data = {"status": "ok", "database": version, "routes": ROUTES_HELP}

            return json_response(data)
        except Exception as e:
            await log_exception(conn, e, route=path, stage="request", request_url=request.url)
            return json_response({"status": "error", "error": str(e)}, status=500)
        finally:
            await conn.close()

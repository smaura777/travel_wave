"""Worker entry point: routing, auth and HTTP responses.

Database code lives in db.py, scheduled searches in schedules.py.
"""

from workers import Response, WorkerEntrypoint
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Awaitable, Callable
from urllib.parse import urlparse, parse_qs
import hmac
import json
import re

import schedules
from db import (
    connect_db, ensure_schema, list_errors, list_schema_objects, log_exception,
    log_exception_new_conn,
)
from schedules import ApiError, ApiRequest, save_result
from serpapi_module import FlightDealsClient, FlightDealsQuery


def json_response(data, status=200, headers=None):
    return Response(
        json.dumps(data, default=str),
        status=status,
        headers={"Content-Type": "application/json", **(headers or {})},
    )


def error_response(e: ApiError):
    return json_response({"status": "error", "error": e.message, **e.extra}, status=e.status)


# ---------------------------------------------------------------------------
# Auth: Authorization: Bearer <ADMIN_TOKEN>
# ---------------------------------------------------------------------------

def _env_str(env, name):
    try:
        value = getattr(env, name)
    except AttributeError:
        return None
    return str(value) if value else None


def check_auth(request, env):
    """None if the request carries the admin token, else an error response."""
    expected = _env_str(env, "ADMIN_TOKEN")
    if not expected:
        # Fail closed: a missing secret must not leave the routes open.
        return json_response(
            {"status": "error", "error": "ADMIN_TOKEN is not configured on this Worker"},
            status=503)
    scheme, _, token = (request.headers.get("Authorization") or "").partition(" ")
    if scheme.lower() != "bearer" or not hmac.compare_digest(
            token.strip().encode(), expected.encode()):
        return json_response(
            {"status": "error", "error": "missing or invalid bearer token"},
            status=401, headers={"WWW-Authenticate": "Bearer"})
    return None


async def read_json_body(request) -> dict:
    text = await request.text()
    if not text or not text.strip():
        return {}
    try:
        body = json.loads(text)
    except ValueError:
        raise ApiError(400, "request body must be JSON") from None
    if not isinstance(body, dict):
        raise ApiError(400, "request body must be a JSON object")
    return body


# ---------------------------------------------------------------------------
# /fetch_deals
# ---------------------------------------------------------------------------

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


async def handle_fetch_deals(req: ApiRequest):
    """Fetch deals for each departure airport, then save every response.

    SerpAPI is called before the database connection opens, so the connection
    isn't held during the slow HTTP calls. Each airport is saved in its own
    transaction: one failure doesn't undo the others.
    """
    try:
        query, departure_ids = parse_deal_request(req.url)
    except ValueError as e:
        raise ApiError(400, str(e)) from None

    client = FlightDealsClient(api_key=req.env.SERPAPI_KEY)
    fetched = client.fetch_many(query.with_departure(c) for c in departure_ids)

    results = {}
    conn = await connect_db(req.env)
    try:
        await ensure_schema(conn)
        for code, r in fetched.items():
            results[code] = await save_result(conn, query.with_departure(code), r,
                                              route="/fetch_deals", request_url=req.url)
    finally:
        await conn.close()

    ok = sum(1 for r in results.values() if r["status"] == "ok")
    status = "ok" if ok == len(results) else ("partial" if ok else "error")
    return (200 if ok else 502), {"status": status, "results": results}


# ---------------------------------------------------------------------------
# Other built-in routes
# ---------------------------------------------------------------------------

async def handle_root(req: ApiRequest):
    version = await req.conn.fetchval("SELECT version()")
    return {"status": "ok", "database": version, "routes": ROUTES_HELP}


async def handle_setup(req: ApiRequest):
    return {"status": "ok", "objects": await list_schema_objects(req.conn)}


async def handle_errors(req: ApiRequest):
    try:
        return {"status": "ok", "errors": await list_errors(req.conn, req.url)}
    except ValueError as e:
        raise ApiError(400, str(e)) from None


# ---------------------------------------------------------------------------
# Routing table
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Route:
    method: str
    path: str                      # e.g. /schedules/{id}
    handler: Callable[[ApiRequest], Awaitable]
    help: str
    auth: bool = True              # needs Authorization: Bearer <ADMIN_TOKEN>
    db: bool = True                # open a connection (and ensure the schema) first

    def compile(self):
        # {id} matches digits only and is passed to the handler as an int.
        return re.compile("^" + re.sub(r"\{(\w+)\}", r"(?P<\1>\\d+)", self.path) + "$")


ROUTES = [
    Route("GET", "/", handle_root, "database version (health check)", auth=False),
    Route("GET", "/setup", handle_setup, "create the schema if needed and list its tables"),
    Route("GET", "/fetch_deals", handle_fetch_deals,
          "?departure_id=JFK[,EWR]&query=...: fetch deals from SerpAPI and save them", db=False),
    Route("GET", "/errors", handle_errors, "?limit=50&level=error|warning: recent error_log rows"),

    Route("GET", "/schedules", schedules.list_schedules,
          "?active=true|false&departure_code=JFK: list scheduled searches"),
    Route("POST", "/schedules", schedules.create_schedules,
          "create schedules (JSON: departure_ids, search fields, run_every, label, ...)"),
    Route("GET", "/schedules/{id}", schedules.get_schedule, "one schedule"),
    Route("PATCH", "/schedules/{id}", schedules.update_schedule,
          "change active, run_every, next_run_at, label, departure_code or search fields"),
    Route("DELETE", "/schedules/{id}", schedules.delete_schedule,
          "delete a schedule (past results are kept)"),
    Route("POST", "/schedules/{id}/run", schedules.run_schedule_now, "run a schedule now"),

    Route("GET", "/configs", schedules.list_configs, "list search configs and their usage"),
    Route("GET", "/configs/{id}", schedules.get_config, "one config and its schedules"),
    Route("DELETE", "/configs/{id}", schedules.delete_config,
          "delete a config that nothing uses"),
]
COMPILED_ROUTES = [(r, r.compile()) for r in ROUTES]

ROUTES_HELP = {
    f"{r.method} {r.path}": r.help + ("" if r.auth else " (no token needed)") for r in ROUTES
}


class Default(WorkerEntrypoint):

    async def fetch(self, request):
        url = request.url
        path = urlparse(url).path.rstrip("/") or "/"
        method = request.method.upper()

        matches = [(r, m) for r, pattern in COMPILED_ROUTES if (m := pattern.match(path))]
        if not matches:
            return json_response(
                {"status": "error", "error": f"no route for {path}", "routes": ROUTES_HELP},
                status=404)
        found = next(((r, m) for r, m in matches if r.method == method), None)
        if found is None:
            allowed = sorted({r.method for r, _ in matches})
            return json_response(
                {"status": "error", "error": f"method {method} not allowed for {path}",
                 "allowed": allowed},
                status=405, headers={"Allow": ", ".join(allowed)})
        route, match = found

        if route.auth and (denied := check_auth(request, self.env)) is not None:
            return denied

        conn = None
        try:
            req = ApiRequest(
                method=method, url=url, env=self.env,
                params={k: int(v) for k, v in match.groupdict().items()},
                query={k: v[-1] for k, v in parse_qs(urlparse(url).query).items()},
                body=await read_json_body(request) if method in ("POST", "PATCH") else {},
            )
            if route.db:
                conn = req.conn = await connect_db(self.env)
                await ensure_schema(conn)
            out = await route.handler(req)
            status, payload = out if isinstance(out, tuple) else (200, out)
            return json_response(payload, status=status)
        except ApiError as e:
            return error_response(e)
        except Exception as e:
            context = {"route": f"{method} {route.path}", "stage": "request", "request_url": url}
            if conn is not None:
                await log_exception(conn, e, **context)
            else:
                await log_exception_new_conn(self.env, e, **context)
            return json_response({"status": "error", "error": str(e)}, status=500)
        finally:
            if conn is not None:
                await conn.close()

    async def scheduled(self, controller, env, ctx):
        """Cron trigger ("0 */6 * * *"): run the scheduled searches that are due."""
        scheduled_time = datetime.fromtimestamp(controller.scheduledTime / 1000, tz=timezone.utc)
        try:
            await schedules.run_due_schedules(self.env, scheduled_time)
        except Exception as e:
            await log_exception_new_conn(self.env, e, route="cron", stage="cron")

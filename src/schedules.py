"""Scheduled searches: the endpoints that manage them and the cron job that runs them.

Handlers take an ApiRequest and return a payload dict, or (status, payload).
They raise ApiError for client errors. entry.py turns all of that into HTTP
responses, so nothing here builds a Response.
"""

from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import asyncpg

from db import (
    connect_db, ensure_schema, log_event, log_exception, save_deals_response,
    upsert_search_config,
)
from serpapi_module import DealsSearchError, FlightDealsClient, FlightDealsQuery

CRON_INTERVAL = timedelta(hours=6)        # matches "0 */6 * * *" in wrangler.jsonc
MIN_RUN_EVERY = CRON_INTERVAL
MAX_RUN_EVERY = timedelta(days=365)
MAX_PER_RUN = 100                         # ~4 s per search: ~7 min, under the 15-min limit
MAX_CONSECUTIVE_FAILURES = 4              # then the schedule is paused
RUN_TIME_BUDGET_S = 12 * 60               # stop starting new searches after this


# ---------------------------------------------------------------------------
# Request / error types shared with entry.py
# ---------------------------------------------------------------------------

class ApiError(Exception):
    """A client error: entry.py returns it as {"status": "error", ...}."""

    def __init__(self, status: int, message: str, **extra):
        super().__init__(message)
        self.status = status
        self.message = message
        self.extra = extra


@dataclass
class ApiRequest:
    method: str
    url: str
    env: Any
    conn: Any = None
    params: dict = field(default_factory=dict)   # from the path, e.g. {"id": 3}
    query: dict = field(default_factory=dict)    # query string, last value per key
    body: dict = field(default_factory=dict)     # parsed JSON body


# ---------------------------------------------------------------------------
# Fetch -> save -> log, shared by /fetch_deals, /schedules/{id}/run and the cron
# ---------------------------------------------------------------------------

async def save_result(conn, query: FlightDealsQuery, fetched, **ctx) -> dict:
    """Save one fetched response (or record its fetch error). Never raises for
    SerpAPI or save failures: they are logged and returned as an error result."""
    code = query.departure_id
    if isinstance(fetched, DealsSearchError):
        await log_event(conn, "error", str(fetched), stage="fetch", departure_code=code,
                        error_type="DealsSearchError",
                        details={"serpapi_status": fetched.status}, **ctx)
        return {"status": "error", "stage": "fetch", "error": str(fetched),
                "serpapi_status": fetched.status}

    serpapi_id = (fetched.get("search_metadata") or {}).get("id")
    try:
        saved = await save_deals_response(conn, query, fetched)
    except Exception as e:
        await log_exception(conn, e, stage="save", departure_code=code,
                            serpapi_id=serpapi_id, **ctx)
        return {"status": "error", "stage": "save", "error": str(e)}

    if saved["skipped"]:
        await log_event(
            conn, "warning",
            f"{saved['deals_skipped']} of {saved['deals_received']} deals skipped",
            stage="save", departure_code=code, serpapi_id=serpapi_id,
            details={"skipped": saved["skipped"][:20]}, **ctx,
        )
    return {"status": "ok", **saved}


async def run_search(conn, client: FlightDealsClient, query: FlightDealsQuery, **ctx) -> dict:
    """Fetch one search from SerpAPI and save it."""
    try:
        fetched = client.fetch_deals(query)
    except DealsSearchError as e:
        fetched = e
    return await save_result(conn, query, fetched, **ctx)


# ---------------------------------------------------------------------------
# Validation helpers
# ---------------------------------------------------------------------------

# Search settings accepted in request bodies: name -> allowed types.
SEARCH_FIELDS = {
    "query": (str,),
    "trip_type": (int,),
    "adults": (int,),
    "children": (int,),
    "infants_in_seat": (int,),
    "infants_on_lap": (int,),
    "stops": (int,),
    "max_price": (int, float),
    "travel_class": (int,),
    "currency": (str,),
    "gl": (str,),
    "hl": (str,),
}
NULLABLE_SEARCH_FIELDS = {"query", "trip_type", "stops", "max_price", "travel_class", "gl", "hl"}


def _reject_unknown(body: dict, allowed: set):
    unknown = set(body) - allowed
    if unknown:
        raise ApiError(400, f"unknown fields: {', '.join(sorted(unknown))}")


def _search_fields(body: dict) -> dict:
    out = {}
    for name, types in SEARCH_FIELDS.items():
        if name not in body:
            continue
        value = body[name]
        if value is None:
            if name not in NULLABLE_SEARCH_FIELDS:
                raise ApiError(400, f"{name} cannot be null")
        elif isinstance(value, bool) or not isinstance(value, types):
            kind = "a number" if float in types else ("an integer" if int in types else "a string")
            raise ApiError(400, f"{name} must be {kind}")
        out[name] = value
    return out


def _airport(value) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"\s*[A-Za-z]{3}\s*", value):
        raise ApiError(400, f"invalid airport code: {value!r} (expected 3 letters, e.g. JFK)")
    return value.strip().upper()


def _build_query(code: str, fields: dict) -> FlightDealsQuery:
    try:
        return FlightDealsQuery(departure_id=code, **fields)
    except ValueError as e:
        raise ApiError(400, str(e)) from None


_RUN_EVERY_RE = re.compile(r"^\s*(\d+)\s*(h|hr|hrs|hour|hours|d|day|days)?\s*$", re.IGNORECASE)


def _parse_run_every(value) -> timedelta:
    """6, "6", "6h", "12 hours", "1 day", "2d" -> timedelta (6 hours minimum)."""
    hours = None
    if isinstance(value, int) and not isinstance(value, bool):
        hours = value
    elif isinstance(value, str) and (m := _RUN_EVERY_RE.match(value)):
        n, unit = int(m[1]), (m[2] or "h").lower()
        hours = n * 24 if unit.startswith("d") else n
    if hours is None:
        raise ApiError(400, "run_every must be a number of hours or e.g. '12 hours', '1 day'")
    interval = timedelta(hours=hours)
    if interval < MIN_RUN_EVERY:
        raise ApiError(400, "run_every must be at least 6 hours (the cron runs every 6 hours)")
    if interval > MAX_RUN_EVERY:
        raise ApiError(400, "run_every must be at most 365 days")
    return interval


def _parse_time(value) -> datetime:
    if not isinstance(value, str):
        raise ApiError(400, "next_run_at must be an ISO 8601 time, e.g. 2026-12-10T06:00:00Z")
    try:
        t = datetime.fromisoformat(value.strip())
    except ValueError:
        raise ApiError(400, f"invalid next_run_at: {value!r}") from None
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


def _optional_str(body: dict, name: str):
    value = body.get(name)
    if value is not None and not isinstance(value, str):
        raise ApiError(400, f"{name} must be a string")
    return value


def _bool(value, name: str) -> bool:
    if not isinstance(value, bool):
        raise ApiError(400, f"{name} must be true or false")
    return value


def _number(value):
    """NUMERIC from the database -> int when whole, else float."""
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    return value


# ---------------------------------------------------------------------------
# Row <-> object conversion
# ---------------------------------------------------------------------------

CONFIG_COLUMNS = """
    c.query, c.trip_type, c.adults, c.children, c.infants_in_seat, c.infants_on_lap,
    c.stops_filter, c.max_price, c.travel_class, c.currency, c.gl, c.hl
"""

SCHEDULE_SELECT = f"""
    SELECT s.id, s.label, s.active, s.departure_code, s.run_every, s.next_run_at,
           s.last_run_at, s.last_status, s.last_error, s.consecutive_failures,
           s.created_at, s.config_id, {CONFIG_COLUMNS}
    FROM scheduled_searches s
    JOIN search_configs c ON c.id = s.config_id
"""

CONFIG_SELECT = f"""
    SELECT c.id, c.created_at, {CONFIG_COLUMNS},
           (SELECT count(*) FROM scheduled_searches s WHERE s.config_id = c.id) AS schedules,
           (SELECT count(*) FROM scheduled_searches s
             WHERE s.config_id = c.id AND s.active)                         AS active_schedules,
           (SELECT count(*) FROM searches x WHERE x.config_id = c.id)       AS searches
    FROM search_configs c
"""


def search_fields_from_row(row) -> dict:
    """A search_configs row (or a join with one) -> the request-body field names."""
    return {
        "query": row["query"],
        "trip_type": row["trip_type"],
        "adults": row["adults"],
        "children": row["children"],
        "infants_in_seat": row["infants_in_seat"],
        "infants_on_lap": row["infants_on_lap"],
        "stops": row["stops_filter"],
        "max_price": _number(row["max_price"]),
        "travel_class": row["travel_class"],
        "currency": row["currency"],
        "gl": row["gl"],
        "hl": row["hl"],
    }


def query_from_row(row) -> FlightDealsQuery:
    """Rebuild the query exactly as stored, so it maps back to the same config row."""
    return FlightDealsQuery(departure_id=row["departure_code"], **search_fields_from_row(row))


def _format_interval(interval: timedelta) -> str:
    hours = interval.total_seconds() / 3600
    if hours % 24 == 0:
        days = int(hours // 24)
        return "1 day" if days == 1 else f"{days} days"
    return f"{hours:g} hours"


def schedule_out(row) -> dict:
    hours = row["run_every"].total_seconds() / 3600
    return {
        "id": row["id"],
        "label": row["label"],
        "active": row["active"],
        "departure_code": row["departure_code"],
        "run_every": _format_interval(row["run_every"]),
        "run_every_hours": hours,
        # Information only: SerpAPI searches per day for this schedule.
        "credits_per_day": round(24 / hours, 2) if row["active"] else 0,
        "next_run_at": row["next_run_at"],
        "last_run_at": row["last_run_at"],
        "last_status": row["last_status"],
        "last_error": row["last_error"],
        "consecutive_failures": row["consecutive_failures"],
        "created_at": row["created_at"],
        "config_id": row["config_id"],
        "search": search_fields_from_row(row),
    }


def config_out(row) -> dict:
    return {
        "id": row["id"],
        "search": search_fields_from_row(row),
        "created_at": row["created_at"],
        "schedules": row["schedules"],
        "active_schedules": row["active_schedules"],
        "searches": row["searches"],
    }


async def _load_schedule(conn, schedule_id: int):
    row = await conn.fetchrow(SCHEDULE_SELECT + " WHERE s.id = $1", schedule_id)
    if row is None:
        raise ApiError(404, f"schedule {schedule_id} not found")
    return row


# ---------------------------------------------------------------------------
# /schedules endpoints
# ---------------------------------------------------------------------------

async def list_schedules(req: ApiRequest):
    """GET /schedules?active=true|false&departure_code=JFK"""
    _reject_unknown(req.query, {"active", "departure_code"})
    where, args = [], []
    if "active" in req.query:
        value = req.query["active"].lower()
        if value not in ("true", "false"):
            raise ApiError(400, "active must be true or false")
        args.append(value == "true")
        where.append(f"s.active = ${len(args)}")
    if "departure_code" in req.query:
        args.append(_airport(req.query["departure_code"]))
        where.append(f"s.departure_code = ${len(args)}")

    sql = SCHEDULE_SELECT + (" WHERE " + " AND ".join(where) if where else "") + " ORDER BY s.id"
    items = [schedule_out(r) for r in await req.conn.fetch(sql, *args)]
    return {
        "status": "ok",
        "count": len(items),
        "credits_per_day": round(sum(i["credits_per_day"] for i in items), 2),
        "schedules": items,
    }


async def get_schedule(req: ApiRequest):
    """GET /schedules/{id}"""
    return {"status": "ok", "schedule": schedule_out(await _load_schedule(req.conn, req.params["id"]))}


async def create_schedules(req: ApiRequest):
    """POST /schedules: one schedule per departure airport, all sharing one config."""
    body = req.body
    _reject_unknown(body, set(SEARCH_FIELDS) | {"departure_id", "departure_ids", "run_every",
                                                "next_run_at", "label", "active"})

    codes = body.get("departure_ids", body.get("departure_id"))
    if isinstance(codes, str):
        codes = codes.split(",")
    if not isinstance(codes, list) or not codes:
        raise ApiError(400, 'departure_ids is required, e.g. ["JFK", "EWR"]')
    codes = list(dict.fromkeys(_airport(c) for c in codes))   # dedupe, keep order

    fields = _search_fields(body)
    queries = [_build_query(c, fields) for c in codes]          # validates the settings
    run_every = _parse_run_every(body.get("run_every", "24 hours"))
    next_run_at = _parse_time(body["next_run_at"]) if body.get("next_run_at") is not None else None
    label = _optional_str(body, "label")
    active = _bool(body.get("active", True), "active")

    conn = req.conn
    try:
        async with conn.transaction():
            config_id = await upsert_search_config(conn, queries[0])
            await conn.executemany(
                "INSERT INTO airports (code) VALUES ($1) ON CONFLICT (code) DO NOTHING",
                [(c,) for c in codes],
            )
            taken = await conn.fetch(
                """
                SELECT id, departure_code FROM scheduled_searches
                WHERE config_id = $1 AND departure_code = ANY($2::text[])
                """,
                config_id, codes,
            )
            if taken:
                raise ApiError(
                    409, "already scheduled with these search settings: "
                         + ", ".join(r["departure_code"] for r in taken),
                    existing_schedule_ids=[r["id"] for r in taken], config_id=config_id,
                )
            ids = []
            for code in codes:
                ids.append(await conn.fetchval(
                    """
                    INSERT INTO scheduled_searches
                        (config_id, departure_code, label, active, run_every, next_run_at)
                    VALUES ($1, $2, $3, $4, $5, COALESCE($6::timestamptz, now()))
                    RETURNING id
                    """,
                    config_id, code, label, active, run_every, next_run_at,
                ))
    except asyncpg.exceptions.UniqueViolationError:
        # Another request created the same schedule between our check and insert.
        raise ApiError(409, "already scheduled with these search settings") from None

    rows = await conn.fetch(SCHEDULE_SELECT + " WHERE s.id = ANY($1::int[]) ORDER BY s.id", ids)
    return 201, {"status": "ok", "schedules": [schedule_out(r) for r in rows]}


async def update_schedule(req: ApiRequest):
    """PATCH /schedules/{id}

    New search settings or departure_code point the schedule at another config
    (found or created); the old config is never edited, so past results keep
    their meaning.
    """
    body = req.body
    _reject_unknown(body, set(SEARCH_FIELDS) | {"departure_code", "run_every", "next_run_at",
                                                "label", "active"})
    if not body:
        raise ApiError(400, "nothing to update")

    conn = req.conn
    row = await _load_schedule(conn, req.params["id"])

    # Validate everything before touching the database.
    search = _search_fields(body)
    code = _airport(body["departure_code"]) if "departure_code" in body else row["departure_code"]
    new_query = None
    if search or "departure_code" in body:
        new_query = _build_query(code, {**search_fields_from_row(row), **search})
    run_every = _parse_run_every(body["run_every"]) if "run_every" in body else None
    if "next_run_at" in body and body["next_run_at"] is None:
        raise ApiError(400, "next_run_at cannot be null")
    next_run_at = _parse_time(body["next_run_at"]) if "next_run_at" in body else None
    label = _optional_str(body, "label")
    active = _bool(body["active"], "active") if "active" in body else None

    sets, args = [], []

    def put(column, value):
        args.append(value)
        sets.append(f"{column} = ${len(args)}")

    try:
        async with conn.transaction():
            if new_query is not None:
                await conn.execute(
                    "INSERT INTO airports (code) VALUES ($1) ON CONFLICT (code) DO NOTHING", code)
                put("config_id", await upsert_search_config(conn, new_query))
                put("departure_code", code)
            if run_every is not None:
                put("run_every", run_every)
            if next_run_at is not None:
                put("next_run_at", next_run_at)
            if "label" in body:
                put("label", label)
            if active is not None:
                put("active", active)
                if active and not row["active"]:
                    sets.append("consecutive_failures = 0")   # fresh start when resumed
            args.append(row["id"])
            await conn.execute(
                f"UPDATE scheduled_searches SET {', '.join(sets)} WHERE id = ${len(args)}", *args)
    except asyncpg.exceptions.UniqueViolationError:
        raise ApiError(409, f"another schedule already runs these search settings from {code}") from None

    return {"status": "ok", "schedule": schedule_out(await _load_schedule(conn, row["id"]))}


async def delete_schedule(req: ApiRequest):
    """DELETE /schedules/{id}: past searches and deals are kept."""
    deleted = await req.conn.fetchval(
        "DELETE FROM scheduled_searches WHERE id = $1 RETURNING id", req.params["id"])
    if deleted is None:
        raise ApiError(404, f"schedule {req.params['id']} not found")
    return {"status": "ok", "deleted": deleted}


async def run_schedule_now(req: ApiRequest):
    """POST /schedules/{id}/run: run it immediately (next_run_at is unchanged)."""
    conn = req.conn
    row = await _load_schedule(conn, req.params["id"])
    client = FlightDealsClient(api_key=req.env.SERPAPI_KEY)
    result = await run_search(conn, client, query_from_row(row),
                              route=f"/schedules/{row['id']}/run", request_url=req.url)
    await record_outcome(conn, row, result)
    ok = result["status"] == "ok"
    return (200 if ok else 502), {"status": result["status"], "schedule_id": row["id"],
                                  "result": result}


# ---------------------------------------------------------------------------
# /configs endpoints (read-only, plus deleting unused ones)
# ---------------------------------------------------------------------------

async def list_configs(req: ApiRequest):
    """GET /configs"""
    rows = await req.conn.fetch(CONFIG_SELECT + " ORDER BY c.id")
    return {"status": "ok", "count": len(rows), "configs": [config_out(r) for r in rows]}


async def _load_config(conn, config_id: int):
    row = await conn.fetchrow(CONFIG_SELECT + " WHERE c.id = $1", config_id)
    if row is None:
        raise ApiError(404, f"config {config_id} not found")
    return row


async def get_config(req: ApiRequest):
    """GET /configs/{id}: the config and the schedules that use it."""
    row = await _load_config(req.conn, req.params["id"])
    schedules = await req.conn.fetch(
        SCHEDULE_SELECT + " WHERE s.config_id = $1 ORDER BY s.id", row["id"])
    return {"status": "ok", "config": config_out(row),
            "schedules": [schedule_out(s) for s in schedules]}


async def delete_config(req: ApiRequest):
    """DELETE /configs/{id}: only when no schedule or past search uses it."""
    row = await _load_config(req.conn, req.params["id"])
    if row["schedules"] or row["searches"]:
        raise ApiError(409, f"config {row['id']} is in use",
                       schedules=row["schedules"], searches=row["searches"])
    try:
        await req.conn.execute("DELETE FROM search_configs WHERE id = $1", row["id"])
    except asyncpg.exceptions.ForeignKeyViolationError:
        raise ApiError(409, f"config {row['id']} is in use") from None
    return {"status": "ok", "deleted": row["id"]}


# ---------------------------------------------------------------------------
# The cron job
# ---------------------------------------------------------------------------

CLAIM_SQL = """
    UPDATE scheduled_searches s
    SET next_run_at = $2::timestamptz + s.run_every
    WHERE s.id IN (
        SELECT id FROM scheduled_searches
        WHERE active AND next_run_at <= $3::timestamptz
        ORDER BY next_run_at, id
        LIMIT $1
        FOR UPDATE SKIP LOCKED
    )
    RETURNING s.id
"""


async def record_outcome(conn, row, result: dict, *, anchor: datetime | None = None) -> bool:
    """Store a run's outcome on its schedule. Returns True if it was paused.

    anchor is the cron's scheduled time; it's None for a manual run, which
    records the result but doesn't reschedule, count failures or pause.
    """
    if result["status"] == "ok":
        await conn.execute(
            """
            UPDATE scheduled_searches
            SET last_run_at = now(), last_status = 'ok', last_error = NULL,
                consecutive_failures = 0
            WHERE id = $1
            """,
            row["id"],
        )
        return False

    error = str(result.get("error") or "unknown error")[:2000]
    if anchor is None:
        await conn.execute(
            """
            UPDATE scheduled_searches
            SET last_run_at = now(), last_status = 'error', last_error = $2
            WHERE id = $1
            """,
            row["id"], error,
        )
        return False

    failures = row["consecutive_failures"] + 1
    # Retry on the next run, then after 12 h, 24 h, ... never later than usual.
    retry_after = min(CRON_INTERVAL * 2 ** (failures - 1), row["run_every"])
    pause = failures >= MAX_CONSECUTIVE_FAILURES
    await conn.execute(
        """
        UPDATE scheduled_searches
        SET last_run_at = now(), last_status = 'error', last_error = $2,
            consecutive_failures = $3, next_run_at = $4,
            active = active AND NOT $5
        WHERE id = $1
        """,
        row["id"], error, failures, anchor + retry_after, pause,
    )
    if pause:
        await log_event(
            conn, "warning",
            f"schedule {row['id']} paused after {failures} failures in a row",
            route="cron", stage="schedule", departure_code=row["departure_code"],
            details={"schedule_id": row["id"], "last_error": error},
        )
    return pause


async def run_due_schedules(env, scheduled_time: datetime) -> dict:
    """Claim up to MAX_PER_RUN due schedules, run them, record the outcomes."""
    started = time.monotonic()
    conn = await connect_db(env)
    try:
        await ensure_schema(conn)
        due_before = max(datetime.now(timezone.utc), scheduled_time) + timedelta(minutes=1)
        claimed = await conn.fetch(CLAIM_SQL, MAX_PER_RUN, scheduled_time, due_before)
        if not claimed:
            return {"claimed": 0}

        rows = await conn.fetch(SCHEDULE_SELECT + " WHERE s.id = ANY($1::int[]) ORDER BY s.id",
                                [r["id"] for r in claimed])
        client = FlightDealsClient(api_key=env.SERPAPI_KEY)
        summary = {"claimed": len(rows), "ok": 0, "error": 0, "paused": 0, "deferred": 0}

        for i, row in enumerate(rows):
            if time.monotonic() - started > RUN_TIME_BUDGET_S:
                rest = [r["id"] for r in rows[i:]]
                await conn.execute(
                    "UPDATE scheduled_searches SET next_run_at = now() WHERE id = ANY($1::int[])",
                    rest)
                summary["deferred"] = len(rest)
                await log_event(conn, "warning",
                                f"time budget reached; {len(rest)} schedules moved to the next run",
                                route="cron", stage="schedule", details={"schedule_ids": rest})
                break
            try:
                result = await run_search(conn, client, query_from_row(row), route="cron")
            except Exception as e:
                await log_exception(conn, e, route="cron", stage="run",
                                    departure_code=row["departure_code"])
                result = {"status": "error", "stage": "run", "error": str(e)}
            summary["ok" if result["status"] == "ok" else "error"] += 1
            summary["paused"] += await record_outcome(conn, row, result, anchor=scheduled_time)

        print(json.dumps({"cron": summary, "scheduled_time": scheduled_time.isoformat()}))
        return summary
    finally:
        await conn.close()

"""Local-calendar boundaries and canonical rollup aggregation.

All base bucket boundaries remain in UTC. Calendar periods use local dates,
including short/long daylight-saving days. Partial first/last periods are
clipped to the requested interval; a rollup is never prorated.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

CALENDAR_RESOLUTIONS = frozenset({"day", "week", "month", "quarter", "year", "range"})
QUARTER_MS = 900_000
HOUR_MS = 3_600_000
MAX_CALENDAR_MS = 366 * 10 * 24 * HOUR_MS
MAX_CALENDAR_SCAN_BUCKETS = 3_000_000
CALENDAR_BATCH_PERIODS = 24


def _next_date(day: date, resolution: str) -> date:
    if resolution == "day":
        return day + timedelta(days=1)
    if resolution == "week":
        return day + timedelta(days=7 - day.weekday())
    if resolution == "month":
        month = day.month
    elif resolution == "quarter":
        month = ((day.month - 1) // 3 + 1) * 3
    else:
        month = 12
    return date(day.year + month // 12, month % 12 + 1, 1)


def period_ranges(
    start: int, end: int, resolution: str, time_zone: str, max_points: int
) -> tuple[tuple[int, int], ...]:
    """Return nonoverlapping exact calendar intervals, clipped at both ends."""
    if not isinstance(time_zone, str) or not time_zone or len(time_zone) > 128:
        raise ValueError("Invalid calendar time zone")
    try:
        zone = ZoneInfo(time_zone)
    except (ZoneInfoNotFoundError, ValueError) as err:
        raise ValueError("Invalid calendar time zone") from err
    if start % QUARTER_MS or end % QUARTER_MS:
        raise ValueError("Calendar range must align to 15-minute UTC boundaries")
    if resolution == "range":
        return ((start, end),)
    periods: list[tuple[int, int]] = []
    cursor = start
    while cursor < end:
        day = datetime.fromtimestamp(cursor / 1000, zone).date()
        next_day = _next_date(day, resolution)
        boundary = datetime(next_day.year, next_day.month, next_day.day, tzinfo=zone)
        boundary_ms = int(boundary.timestamp() * 1000)
        if datetime.fromtimestamp(boundary_ms / 1000, zone).replace(tzinfo=None) != boundary.replace(tzinfo=None):
            raise ValueError("Nonexistent local calendar boundary")
        if boundary.replace(fold=1).utcoffset() != boundary.utcoffset():
            raise ValueError("Ambiguous local calendar boundary")
        stop = min(end, boundary_ms)
        if stop <= cursor or stop % QUARTER_MS:
            raise ValueError("Calendar boundary cannot align to canonical rollups")
        periods.append((cursor, stop))
        if len(periods) > max_points:
            raise ValueError("Requested calendar range exceeds the point budget")
        cursor = stop
    return tuple(periods)


def calendar_base(periods: tuple[tuple[int, int], ...]) -> str:
    """Choose the coarsest base grid that exactly partitions all intervals."""
    return "1h" if all(a % HOUR_MS == 0 and b % HOUR_MS == 0 for a, b in periods) else "15m"


def calendar_sql(
    table: str,
    statistic: str,
    metric_ids: list[str],
    periods: tuple[tuple[int, int], ...],
    step_ms: int,
    allow_partial: bool,
) -> tuple[str, dict[str, str | int | float]]:
    """Aggregate canonical latest revisions, never summing old revisions.

    Table and statistic have already been validated by the provider against
    the trusted registry. The caller supplies bounded adjacent intervals.
    """
    params: dict[str, str | int | float] = {
        f"metric{i}": key for i, key in enumerate(metric_ids)
    }
    placeholders = ",".join("$" + k for k in params)
    cases: list[str] = []
    for i, (a, b) in enumerate(periods):
        params[f"start{i}"] = a
        params[f"end{i}"] = b
        cases.append(f"WHEN bucket_start_ns < CAST($end{i} AS BIGINT)*1000000 THEN CAST($start{i} AS BIGINT)")
    seconds = step_ms // 1000
    valid = (
        "v IS NOT NULL AND coverage_seconds > 0 "
        f"AND coverage_seconds <= {seconds}.000001 "
        f"AND bucket_start_ns % {step_ms * 1_000_000} = 0 "
        "AND quality IS NOT NULL AND quality <> 'gap'"
    )
    if not allow_partial:
        valid += f" AND quality NOT LIKE '%gap%' AND coverage_seconds >= {seconds - 0.000001:.6f}"
    functions = {
        "change": "SUM(valid_value)",
        "active_seconds": "SUM(valid_value)",
        "inactive_seconds": "SUM(valid_value)",
        "transition_count": "SUM(valid_value)",
        "mean": "SUM(valid_value * covered)/NULLIF(SUM(covered),0)",
        "min": "MIN(valid_value)",
        "max": "MAX(valid_value)",
        "last": "LAST_VALUE(valid_value ORDER BY bucket_start_ns)",
        "start_value": "FIRST_VALUE(valid_value ORDER BY bucket_start_ns)",
        "end_value": "LAST_VALUE(valid_value ORDER BY bucket_start_ns)",
    }
    sql = (
        f"WITH ranked AS (SELECT metric_id,bucket_start_ns,{statistic} AS v,"
        "quality,coverage_seconds,ROW_NUMBER() OVER "
        "(PARTITION BY metric_id,bucket_start_ns ORDER BY time DESC) rn "
        f"FROM {table} WHERE metric_id IN ({placeholders}) "
        "AND bucket_start_ns >= CAST($start0 AS BIGINT)*1000000 "
        f"AND bucket_start_ns < CAST($end{len(periods)-1} AS BIGINT)*1000000), "
        "mapped AS (SELECT metric_id,bucket_start_ns,CASE "
        + " ".join(cases)
        + f" END AS period_ms,CASE WHEN {valid} THEN v ELSE NULL END AS valid_value,"
        f"CASE WHEN {valid} THEN LEAST(coverage_seconds,{seconds}.0) ELSE 0.0 END AS covered "
        "FROM ranked WHERE rn=1) "
        f"SELECT metric_id,period_ms,{functions[statistic]} AS value,"
        "SUM(covered) AS coverage_seconds,COUNT(*) AS buckets,"
        "COUNT(valid_value) AS valid_buckets FROM mapped GROUP BY metric_id,period_ms "
        "ORDER BY metric_id,period_ms"
    )
    return sql, params

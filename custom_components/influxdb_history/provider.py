"""Bounded, revision-aware historical rollup queries and shared caching.

No SQL, database address, or credentials are accepted from callers. The
installed metric registry owns profile, table, source identity and retention.
"""
from __future__ import annotations

import asyncio
from collections import OrderedDict, defaultdict
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
import math
import re
import time
from typing import NotRequired, TypedDict

from .events import EVENT_PROFILES, EVENT_PAGE_SIZE, MAX_EVENT_ROWS, event_sql, event_key, state_timeline
from .periods import (
    CALENDAR_BATCH_PERIODS,
    CALENDAR_RESOLUTIONS,
    MAX_CALENDAR_MS,
    MAX_CALENDAR_SCAN_BUCKETS,
    calendar_base,
    calendar_sql,
    period_ranges,
)

QUARTER_MS = 900_000
HOUR_MS = 3_600_000
MINUTE_MS = 60_000
ROW_LIMIT = 500
MAX_METRICS = 32
MAX_POINTS = 3000
MAX_TOTAL_POINTS = 12_000
MAX_TIMESTAMP_MS = 9_223_372_036_854
CACHE_TTL_MS = 30_000
CACHE_ENTRIES = 64
METRIC_ID = re.compile(r"[a-z0-9_][a-z0-9_-]{0,127}\Z")
ENTITY_ID = re.compile(r"[a-z][a-z0-9_]*\.[a-z0-9_]+\Z")
GAUGE_PROFILES = frozenset({"gauge", "gauge_fallback", "gauge_field"})
COUNTER_PROFILES = frozenset({"counter_total", "counter_total_increasing"})
GAUGE_STATS = frozenset({"mean", "min", "max", "last"})
COUNTER_STATS = frozenset({"change", "start_value", "end_value"})
BINARY_STATS = frozenset({"active_seconds", "inactive_seconds", "transition_count"})
RESOLUTIONS = ("auto", "1s", "5s", "10s", "30s", "1m", "5m", "15m", "1h", "day", "week", "month", "quarter", "year", "range", "events")
STEPS = {"1s": 1000, "5s": 5000, "10s": 10_000, "30s": 30_000,
         "1m": MINUTE_MS, "5m": 300_000, "15m": QUARTER_MS, "1h": HOUR_MS}
SAMPLE_RESOLUTIONS = tuple(STEPS)
ROLLUP_RESOLUTIONS = ("15m", "1h")
SAMPLE_BATCH_METRICS = 4
RAW_TABLE = re.compile(r"sensor(?:__[a-z0-9_]+)?\Z")

Row = Mapping[str, object]
Parameters = dict[str, str | int | float]
Query = Callable[[str, Parameters], Awaitable[Sequence[Row]]]
ReadPermission = Callable[[str], bool]


class HistoryError(ValueError):
    """A rejected or incomplete historical-data request."""


class PointSeries(TypedDict):
    resolution: str
    step_ms: int | None
    unit: str | None
    statistic: str
    points: list[list[int | float | str | None]]
    quality: list[str]
    coverage: list[float | None]
    period_ends_ms: NotRequired[list[int]]


class SeriesResult(TypedDict):
    series: dict[str, PointSeries]


def _ceil(value: int, step: int) -> int:
    return -(-value // step) * step


def _bounds(start_ms: int, end_ms: int, resolution: str, source: str) -> tuple[int, int]:
    step = STEPS[resolution]
    start = _ceil(start_ms, step)
    # Raw sample peaks include only completed minutes within the request.
    end = end_ms // step * step if source == "samples" else _ceil(end_ms, step)
    return start, max(start, end)


@dataclass(frozen=True, slots=True)
class SeriesRequest:
    """A UTC millisecond, half-open time window and bounded series selection."""

    metric_ids: tuple[str, ...]
    start_ms: int
    end_ms: int
    resolution: str
    statistic: str
    max_points: int
    allow_partial: bool
    source: str
    fill: str
    time_zone: str
    periods: tuple[tuple[int, int], ...]

    @classmethod
    def create(
        cls,
        metric_ids: Sequence[str],
        start_ms: int,
        end_ms: int,
        *,
        resolution: str = "auto",
        statistic: str = "mean",
        max_points: int = 500,
        allow_partial: bool = False,
        source: str = "auto",
        fill: str = "none",
        time_zone: str = "UTC",
    ) -> SeriesRequest:
        if (
            isinstance(metric_ids, (str, bytes))
            or not 1 <= len(metric_ids) <= MAX_METRICS
            or any(not isinstance(key, str) or not METRIC_ID.fullmatch(key)
                   for key in metric_ids)
            or len(set(metric_ids)) != len(metric_ids)
        ):
            raise HistoryError("Invalid or duplicate metric IDs")
        if not isinstance(resolution, str) or resolution not in RESOLUTIONS:
            raise HistoryError("Unsupported resolution")
        is_calendar = resolution in CALENDAR_RESOLUTIONS
        if (
            type(start_ms) is not int
            or type(end_ms) is not int
            or not 0 <= start_ms < end_ms <= MAX_TIMESTAMP_MS
            or end_ms - start_ms > (MAX_CALENDAR_MS if is_calendar else MAX_POINTS * HOUR_MS)
        ):
            raise HistoryError("Invalid or excessive historical range")
        if statistic not in GAUGE_STATS | COUNTER_STATS | BINARY_STATS | {"state"}:
            raise HistoryError("Unsupported statistic")
        if type(max_points) is not int or not 1 <= max_points <= MAX_POINTS:
            raise HistoryError("Invalid point budget")
        if type(allow_partial) is not bool:
            raise HistoryError("Invalid partial-coverage policy")
        if source not in ("auto", "samples", "rollup") or fill not in ("none", "hold"):
            raise HistoryError("Unsupported source or fill policy")
        # Preserve the original 1m/max request contract for existing clients.
        if source == "auto" and resolution == "1m" and statistic != "max":
            raise HistoryError("Legacy one-minute resolution requires max; select source=samples explicitly")
        source = ("samples" if resolution in STEPS and resolution not in ROLLUP_RESOLUTIONS else "rollup") if source == "auto" else source
        if resolution == "events" and (statistic != "state" or source != "rollup" or allow_partial or fill != "none"):
            raise HistoryError("State timeline requires resolution=events, statistic=state")
        if statistic == "state" and resolution != "events":
            raise HistoryError("State statistic requires event resolution")
        if source == "samples" and (is_calendar or allow_partial or statistic not in GAUGE_STATS):
            raise HistoryError("Raw sample queries require fixed resolution and an observed statistic, without duration coverage")
        if source == "rollup" and resolution in STEPS and resolution not in ROLLUP_RESOLUTIONS:
            raise HistoryError("Raw resolution requires source=samples")
        if fill == "hold" and (source != "samples" or statistic == "mean"):
            raise HistoryError("State hold requires raw samples and max, min or last")
        if not isinstance(time_zone, str):
            raise HistoryError("Invalid time zone")
        periods: tuple[tuple[int, int], ...] = ()
        if is_calendar:
            try:
                periods = period_ranges(start_ms, end_ms, resolution, time_zone, max_points)
            except ValueError as err:
                raise HistoryError(str(err)) from err
            base = STEPS[calendar_base(periods)]
            if (end_ms - start_ms) // base * len(metric_ids) > MAX_CALENDAR_SCAN_BUCKETS:
                raise HistoryError("Calendar query exceeds the scan budget")
        if resolution in STEPS:
            step = STEPS[resolution]
            start, end = _bounds(start_ms, end_ms, resolution, source)
            if (end - start) // step > max_points:
                raise HistoryError("Requested range exceeds the point budget")
        return cls(tuple(sorted(metric_ids)), start_ms, end_ms, resolution,
                   statistic, max_points, allow_partial, source, fill, time_zone, periods)

    def bounds(self, resolution: str) -> tuple[int, int]:
        """Return the aligned, half-open range of logical bucket timestamps."""
        return _bounds(self.start_ms, self.end_ms, resolution, self.source)

    def point_count(self, resolution: str) -> int:
        if resolution == "events":
            return self.max_points
        if resolution in CALENDAR_RESOLUTIONS:
            return len(self.periods)
        start, end = self.bounds(resolution)
        return (end - start) // STEPS[resolution]


@dataclass(frozen=True, slots=True)
class RawNumeric:
    """Trusted, unit-specific single-source numeric measurement identity."""

    table: str
    entity: str
    unit: str | None
    state_class: str
    minimum: int | float | None
    maximum: int | float | None

    @classmethod
    def from_row(cls, row: Row, primary: str, fallback: str) -> RawNumeric | None:
        table = row.get("source_table")
        entity = row.get("primary_entity")
        unit = row.get("unit_of_measurement")
        expected_class = {
            "gauge": "measurement",
            "counter_total": "total",
            "counter_total_increasing": "total_increasing",
        }.get(row.get("profile"))
        if (
            expected_class is None
            or fallback
            or not primary.startswith("sensor.")
            or not isinstance(entity, str)
            or primary != "sensor." + entity
            or not isinstance(table, str)
            or len(table) > 120
            or not RAW_TABLE.fullmatch(table)
            or row.get("value_field") != "value"
            or row.get("state_class") != expected_class
            or not isinstance(unit, str)
            or not unit
            or (unit == "none" and table != "sensor")
        ):
            return None
        try:
            minimum = _numeric(row.get("min_valid"))
            maximum = _numeric(row.get("max_valid"))
        except HistoryError:
            return None
        if minimum is not None and maximum is not None and minimum > maximum:
            return None
        return cls(table, entity, None if unit == "none" else unit, expected_class, minimum, maximum)


@dataclass(frozen=True, slots=True)
class Metric:
    """The current trusted registry definition of a supported metric."""

    metric_id: str
    primary: str
    fallback: str
    profile: str
    unit: str | None
    table_15m: str
    table_1h: str
    raw: RawNumeric | None
    event_table: str

    @classmethod
    def from_row(cls, row: Row) -> Metric:
        metric_id = row.get("metric_id")
        primary = row.get("primary_status_entity")
        fallback = row.get("fallback_status_entity") or ""
        profile = row.get("profile")
        unit = row.get("unit_of_measurement")
        if (
            not isinstance(metric_id, str)
            or not METRIC_ID.fullmatch(metric_id)
            or not isinstance(primary, str)
            or not ENTITY_ID.fullmatch(primary)
            or not isinstance(fallback, str)
            or (fallback and not ENTITY_ID.fullmatch(fallback))
            or not isinstance(profile, str)
            or profile not in GAUGE_PROFILES | COUNTER_PROFILES | EVENT_PROFILES
            or (profile == "gauge_fallback" and not fallback)
            or (unit is not None and not isinstance(unit, str))
        ):
            raise HistoryError("Metric registry definition is unsupported or invalid")
        family = "gauge" if profile in GAUGE_PROFILES else "counter" if profile in COUNTER_PROFILES else "binary_state"
        event_table = ""
        if profile in EVENT_PROFILES:
            event_table = row.get("event_table")
            if (
                fallback or not isinstance(event_table, str) or len(event_table) > 120
                or not re.fullmatch(r"ha_event_[a-zA-Z0-9_]+", event_table)
            ):
                raise HistoryError("Unsupported or invalid event table")
        tables = []
        for resolution in ("15m", "1h"):
            enabled = row.get("rollup_" + resolution)
            table = row.get("output_table_" + resolution)
            if type(enabled) is not bool:
                raise HistoryError("Invalid metric registry rollup setting")
            if not enabled:
                tables.append("")
                continue
            if profile in ("event", "event_field"):
                raise HistoryError("State event profiles cannot have numeric rollups")
            pattern = rf"ha_{family}_{resolution}_[a-z0-9_]+_revision"
            legacy = family == "gauge" and table == f"sensor__temperature_{resolution}_revision"
            if (
                not isinstance(table, str)
                or len(table) > 120
                or not (re.fullmatch(pattern, table) or legacy)
            ):
                raise HistoryError("Unsupported rollup table in metric registry")
            tables.append(table)
        return cls(metric_id, primary, fallback, profile,
                   None if unit in (None, "", "none") else unit, *tables,
                   RawNumeric.from_row(row, primary, fallback), event_table)

    def table(self, resolution: str, request: SeriesRequest | None = None) -> str:
        if resolution == "events":
            return self.event_table
        if request is not None and request.source == "samples":
            if self.raw is None:
                raise HistoryError("Unsupported raw measurement source")
            return self.raw.table
        if resolution in CALENDAR_RESOLUTIONS:
            if request is None:
                raise HistoryError("Calendar query requires explicit range")
            resolution = calendar_base(request.periods)
        return self.table_15m if resolution == "15m" else self.table_1h

    def authorize(self, can_read: ReadPermission) -> None:
        if not can_read(self.primary) or (self.fallback and not can_read(self.fallback)):
            raise HistoryError("Insufficient entity read permission")

    def select_resolution(self, request: SeriesRequest) -> str:
        if request.resolution == "events":
            if self.profile not in EVENT_PROFILES or not self.event_table:
                raise HistoryError("Metric does not have a registered event timeline")
            return "events"
        if request.source == "samples":
            if self.raw is None:
                raise HistoryError("Raw samples require a validated single-source numeric metric")
            if self.profile in COUNTER_PROFILES and request.statistic not in ("max", "last"):
                raise HistoryError("Raw counter snapshots only support max or last statistic")
            if request.fill == "hold" and self.profile != "gauge":
                raise HistoryError("State hold is only valid for measurement gauges")
            resolutions = SAMPLE_RESOLUTIONS if request.resolution == "auto" else (request.resolution,)
            for resolution in resolutions:
                if request.point_count(resolution) <= request.max_points:
                    return resolution
            raise HistoryError("Requested raw range exceeds supported point budget")
        allowed = (GAUGE_STATS if self.profile in GAUGE_PROFILES else
                   COUNTER_STATS if self.profile in COUNTER_PROFILES else
                   BINARY_STATS if self.profile == "binary_state" else frozenset())
        if request.statistic not in allowed:
            raise HistoryError("Requested statistic is unsupported for this metric profile")
        if request.allow_partial and self.profile not in GAUGE_PROFILES:
            raise HistoryError("Counter and binary statistics do not allow partial coverage")
        resolutions = ROLLUP_RESOLUTIONS if request.resolution == "auto" else (request.resolution,)
        for resolution in resolutions:
            if self.table(resolution, request) and request.point_count(resolution) <= request.max_points:
                return resolution
        raise HistoryError("Requested range or resolution exceeds supported point budget")


def _metric_parameters(metric_ids: Sequence[str]) -> tuple[str, Parameters]:
    params: Parameters = {f"metric{i}": key for i, key in enumerate(metric_ids)}
    return ",".join("$" + key for key in params), params


def _registry_sql(metric_ids: Sequence[str]) -> tuple[str, Parameters]:
    placeholders, params = _metric_parameters(metric_ids)
    sql = (
        "WITH ranked AS (SELECT metric_id,primary_status_entity,"
        "fallback_status_entity,profile,unit_of_measurement,enabled,"
        "primary_entity,source_table,value_field,state_class,min_valid,max_valid,"
        "event_table,"
        "rollup_15m,rollup_1h,output_table_15m,output_table_1h,"
        "ROW_NUMBER() OVER (PARTITION BY metric_id ORDER BY time DESC) AS rn "
        "FROM ha_rollup_metric_registry WHERE metric_id IN (" + placeholders + ")) "
        "SELECT metric_id,primary_status_entity,fallback_status_entity,profile,"
        "unit_of_measurement,enabled,rollup_15m,rollup_1h,output_table_15m,"
        "output_table_1h,primary_entity,source_table,value_field,state_class,"
        "min_valid,max_valid,event_table FROM ranked WHERE rn=1"
    )
    return sql, params


def _sample_sql(
    table: str, metrics: Sequence[Metric], start_ms: int, end_ms: int,
    resolution: str, statistic: str, *, hold: bool = False, seed: bool = False,
) -> tuple[str, Parameters]:
    """Return observed sample aggregates or availability-aware hold evidence."""
    params: Parameters = {
        "start_iso": datetime.fromtimestamp(start_ms / 1000, timezone.utc).isoformat(),
        "end_iso": datetime.fromtimestamp(end_ms / 1000, timezone.utc).isoformat(),
    }
    interval = {"1s": "1 second", "5s": "5 seconds", "10s": "10 seconds", "30s": "30 seconds",
                "1m": "1 minute", "5m": "5 minutes",
                "15m": "15 minutes", "1h": "1 hour"}[resolution]
    step_ns = STEPS[resolution] * 1_000_000
    queries: list[str] = []
    for index, metric in enumerate(metrics):
        source = metric.raw
        if source is None or source.table != table:
            raise HistoryError("Invalid raw measurement source")
        params[f"metric{index}"] = metric.metric_id
        params[f"source{index}"] = source.entity
        if source.unit is not None:
            params[f"unit{index}"] = source.unit
        params[f"class{index}"] = source.state_class
        time_filter = ("time < CAST($start_iso AS TIMESTAMP)" if seed else
                       "time >= CAST($start_iso AS TIMESTAMP) AND time < CAST($end_iso AS TIMESTAMP)")
        filters = [
            f"entity_id=$source{index}",
            "domain='sensor'",
            f"state_class=$class{index}",
            f"unit_of_measurement=$unit{index}" if source.unit is not None else "unit_of_measurement IS NULL",
            time_filter,
        ]
        validity = ["value IS NOT NULL"]
        if source.minimum is not None:
            params[f"minimum{index}"] = source.minimum
            validity.append(f"value >= $minimum{index}")
        if source.maximum is not None:
            params[f"maximum{index}"] = source.maximum
            validity.append(f"value <= $maximum{index}")
        if not hold:
            func = {"max": "MAX(value)", "min": "MIN(value)", "mean": "AVG(value)",
                    "last": "LAST_VALUE(value ORDER BY time)"}[statistic]
            queries.append(
                f"SELECT $metric{index} AS metric_id, "
                f"CAST(date_bin(INTERVAL '{interval}', time) AS BIGINT) AS bucket_start_ns, "
                f"{func} AS value, COUNT(value) AS samples "
                f"FROM {table} WHERE " + " AND ".join(filters + validity)
                + f" GROUP BY date_bin(INTERVAL '{interval}', time)"
            )
            continue
        # Invalid readings and explicit unavailable/unknown transitions
        # clear carried state. An available status alone never revives it.
        params[f"entity{index}"] = metric.primary
        numeric_events = (
            "SELECT CAST(time AS BIGINT) AS event_ns, "
            "CASE WHEN " + " AND ".join(validity) + " THEN value ELSE NULL END AS v, "
            f"0 AS priority FROM {table} WHERE " + " AND ".join(filters)
        )
        status_events = (
            "SELECT CAST(time AS BIGINT) AS event_ns, CAST(NULL AS DOUBLE) AS v, "
            f"1 AS priority FROM ha_entity_status WHERE ha_status_entity=$entity{index} "
            "AND ha_status IN ('unknown','unavailable') AND " + time_filter
        )
        if seed:
            # Read at most the last numeric event and last invalidating
            # status before the range, including invalid numeric evidence.
            events = (
                "SELECT * FROM (" + numeric_events + " ORDER BY event_ns DESC LIMIT 1) "
                "UNION ALL SELECT * FROM (" + status_events + " ORDER BY event_ns DESC LIMIT 1)"
            )
            queries.append(
                f"SELECT $metric{index} AS metric_id, "
                "LAST_VALUE(v ORDER BY event_ns, priority) AS seed_value "
                f"FROM ({events})"
            )
        else:
            events = numeric_events + " UNION ALL " + status_events
            func = {"max": "MAX(v)", "min": "MIN(v)", "last":
                    "LAST_VALUE(v ORDER BY event_ns, priority)"}[statistic]
            queries.append(
                f"SELECT $metric{index} AS metric_id, "
                f"CAST(event_ns/{step_ns} AS BIGINT)*{step_ns} AS bucket_start_ns, "
                f"{func} AS value, LAST_VALUE(v ORDER BY event_ns, priority) AS last_value, "
                f"COUNT(v) AS samples FROM ({events}) GROUP BY bucket_start_ns"
            )
    return " UNION ALL ".join(queries), params


def _series_sql(
    table: str,
    statistic: str,
    metric_ids: Sequence[str],
    start_ms: int,
    end_ms: int,
) -> tuple[str, Parameters]:
    # The table and field are derived from validated registry/profile metadata.
    placeholders, params = _metric_parameters(metric_ids)
    params.update(start_ms=start_ms, end_ms=end_ms)
    sql = (
        f"WITH ranked AS (SELECT metric_id,bucket_start_ns,{statistic} AS value,"
        "quality,coverage_ratio,ROW_NUMBER() OVER "
        "(PARTITION BY metric_id,bucket_start_ns ORDER BY time DESC) AS revision_rank "
        f"FROM {table} WHERE metric_id IN ({placeholders}) "
        "AND bucket_start_ns >= CAST($start_ms AS BIGINT) * 1000000 "
        "AND bucket_start_ns < CAST($end_ms AS BIGINT) * 1000000) "
        "SELECT metric_id,bucket_start_ns,value,quality,coverage_ratio FROM ranked "
        "WHERE revision_rank=1 ORDER BY metric_id,bucket_start_ns"
    )
    return sql, params


def _numeric(value: object) -> float | int | None:
    if value is None:
        return None
    if type(value) not in (int, float) or not math.isfinite(value):
        raise HistoryError("Malformed numeric historical value")
    return value


def _row_time(row: Row) -> int:
    ns = row.get("bucket_start_ns")
    if type(ns) is not int or ns < 0 or ns % 1_000_000:
        raise HistoryError("Invalid logical bucket timestamp")
    return ns // 1_000_000


def _as_point(row: Row, allow_partial: bool) -> tuple[int | float | None, str, float | None]:
    value = _numeric(row.get("value"))
    quality = row.get("quality")
    coverage = _numeric(row.get("coverage_ratio"))
    if not isinstance(quality, str) or coverage is None or not 0 <= coverage <= 1.000000001:
        raise HistoryError("Invalid rollup coverage or quality")
    # Complete gaps never acquire a value. A caller may explicitly display
    # observed gauge values from a partial bucket, retaining quality/coverage.
    if (coverage == 0 or quality == "gap"
        or (not allow_partial and ("gap" in quality or coverage < 0.999999999))):
        value = None
    return value, quality, float(coverage)


def _as_raw_sample(row: Row, statistic: str, hold: bool) -> tuple[int | float | None, str, float | None]:
    samples = row.get("samples")
    value = _numeric(row.get("value"))
    if type(samples) is not int or samples < 0:
        raise HistoryError("Invalid raw sample count")
    if hold and value is None and (samples == 0 or statistic == "last"):
        return None, "unavailable", None
    if samples == 0 or value is None:
        raise HistoryError("Invalid raw sample peak")
    quality = {"max": "observed_peak", "min": "observed_min",
               "mean": "observed_mean", "last": "observed_last"}[statistic]
    return value, quality, None


class HistoryProvider:
    """Query a shared bounded cache, always rechecking entity read access."""

    def __init__(self, query: Query, *, clock: Callable[[], int] | None = None) -> None:
        self._query = query
        self._clock = clock or (lambda: time.monotonic_ns() // 1_000_000)
        self._cache: OrderedDict[tuple, tuple[int, SeriesResult]] = OrderedDict()
        self._cache_lock = asyncio.Lock()
        self._transport_lock = asyncio.Lock()
        self._closed = False

    def clear(self) -> None:
        """Invalidate all cached data and close this provider."""
        self._closed = True
        self._cache.clear()

    async def _rows(self, sql: str, params: Parameters) -> Sequence[Row]:
        async with self._transport_lock:
            if self._closed:
                raise HistoryError("Historical provider is not available")
            rows = await self._query(sql, params)
        if len(rows) > ROW_LIMIT:
            raise HistoryError("Historical query exceeded its row limit")
        return rows

    async def _metrics(self, request: SeriesRequest, can_read: ReadPermission) -> tuple[Metric, ...]:
        sql, params = _registry_sql(request.metric_ids)
        rows = await self._rows(sql, params)
        definitions: dict[str, Metric] = {}
        for row in rows:
            if row.get("enabled") is not True:
                continue
            metric = Metric.from_row(row)
            if metric.metric_id not in request.metric_ids or metric.metric_id in definitions:
                raise HistoryError("Unexpected or duplicate metric registry row")
            metric.authorize(can_read)
            definitions[metric.metric_id] = metric
        if set(definitions) != set(request.metric_ids):
            raise HistoryError("Requested metric is not registered or enabled")
        return tuple(definitions[key] for key in request.metric_ids)

    async def get(self, request: SeriesRequest, can_read: ReadPermission) -> SeriesResult:
        """Fetch canonical series; never return cached data without authorization."""
        metrics = await self._metrics(request, can_read)
        plans = tuple((metric, metric.select_resolution(request)) for metric in metrics)
        if sum(request.point_count(resolution) for _, resolution in plans) > MAX_TOTAL_POINTS:
            raise HistoryError("Combined request exceeds total point budget")
        key = (request, plans)
        async with self._cache_lock:
            if self._closed:
                raise HistoryError("Historical provider is not available")
            now = self._clock()
            cached = self._cache.get(key)
            if cached is not None and cached[0] > now:
                self._cache.move_to_end(key)
                return cached[1]
            result = await self._fetch(request, plans)
            if self._closed:
                raise HistoryError("Historical provider is not available")
            self._cache[key] = (self._clock() + CACHE_TTL_MS, result)
            self._cache.move_to_end(key)
            while len(self._cache) > CACHE_ENTRIES:
                self._cache.popitem(last=False)
            return result

    async def _fetch(
        self, request: SeriesRequest, plans: Sequence[tuple[Metric, str]]
    ) -> SeriesResult:
        groups: dict[tuple[str, str], list[Metric]] = defaultdict(list)
        for metric, resolution in plans:
            groups[(metric.table(resolution, request), resolution)].append(metric)
        series: dict[str, PointSeries] = {}
        for (table, resolution), metrics in groups.items():
            if resolution == "events":
                for metric in metrics:
                    series[metric.metric_id] = await self._fetch_events(request, metric)
            elif resolution in CALENDAR_RESOLUTIONS:
                series.update(await self._fetch_calendar(request, table, resolution, metrics))
            else:
                size = SAMPLE_BATCH_METRICS if request.source == "samples" else len(metrics)
                for offset in range(0, len(metrics), size):
                    series.update(await self._fetch_group(request, table, resolution, metrics[offset:offset + size]))
        # For automatic requests, a missing leading fine-resolution bucket can
        # mean the requested history predates the short-term backfill. Prefer
        # the existing hourly evidence if it covers the left boundary; do not
        # fill missing individual fine buckets using different resolutions.
        if request.resolution == "auto" and request.source == "rollup":
            coarse: dict[str, list[Metric]] = defaultdict(list)
            for metric, resolution in plans:
                fine = series[metric.metric_id]
                if (resolution == "15m" and metric.table_1h
                    and fine["quality"] and fine["quality"][0] == "missing"
                    and request.point_count("1h") <= request.max_points):
                    coarse[metric.table_1h].append(metric)
            for table, metrics in coarse.items():
                replacements = await self._fetch_group(request, table, "1h", metrics)
                for key, replacement in replacements.items():
                    if replacement["quality"] and replacement["quality"][0] != "missing":
                        series[key] = replacement
        return {"series": series}

    async def _fetch_events(self, request: SeriesRequest, metric: Metric) -> PointSeries:
        """Read both durable event lanes with bounded keyset pagination."""
        sql, params = event_sql(metric.event_table, metric.metric_id, metric.profile,
                                request.start_ms, request.end_ms, seed=True)
        seed = await self._rows(sql, params)
        events: list[Row] = []
        cursor: tuple[int, str] | None = None
        try:
            if len(seed) > 2:
                raise ValueError("Unexpected event seed count")
            while True:
                sql, params = event_sql(metric.event_table, metric.metric_id, metric.profile,
                                        request.start_ms, request.end_ms, cursor=cursor)
                rows = await self._rows(sql, params)
                # SQL ORDER BY/LIMIT selects the page; the HA reader may
                # serialize its rows in a different order. Advance using the
                # greatest logical key, not the final transport row.
                keys = sorted(event_key(row, metric.metric_id, metric.profile) for row in rows)
                if len(keys) != len(set(keys)):
                    raise ValueError("Unexpected duplicate logical event")
                if keys and cursor is not None and keys[0] <= cursor:
                    raise ValueError("Historical event pagination did not advance")
                events.extend(rows)
                if len(events) > min(MAX_EVENT_ROWS, request.max_points * 4):
                    raise ValueError("State timeline exceeds the event read budget")
                if len(rows) < EVENT_PAGE_SIZE:
                    break
                cursor = keys[-1]
            points, qualities = state_timeline(
                seed, events, metric.metric_id, metric.profile,
                request.start_ms, request.end_ms, request.max_points,
            )
        except ValueError as err:
            raise HistoryError(str(err)) from err
        return {
            "resolution": "events", "step_ms": None, "unit": None, "statistic": "state",
            "points": points, "quality": qualities, "coverage": [None] * len(points),
        }

    @staticmethod
    def _series_unit(metric: Metric, statistic: str) -> str | None:
        if statistic in ("active_seconds", "inactive_seconds"):
            return "s"
        if statistic == "transition_count":
            return None
        return metric.unit

    async def _fetch_calendar(
        self, request: SeriesRequest, table: str, resolution: str, metrics: Sequence[Metric]
    ) -> dict[str, PointSeries]:
        """Combine complete base buckets into exact local calendar ranges."""
        periods = request.periods
        step = STEPS[calendar_base(periods)]
        metric_ids = [metric.metric_id for metric in metrics]
        data: dict[str, dict[int, tuple[int | float | None, str, float | None]]] = {
            key: {} for key in metric_ids
        }
        size = min(CALENDAR_BATCH_PERIODS, ROW_LIMIT // len(metrics))
        for offset in range(0, len(periods), size):
            batch = periods[offset:offset + size]
            expected = {a: b for a, b in batch}
            sql, params = calendar_sql(
                table, request.statistic, metric_ids, batch, step, request.allow_partial
            )
            for row in await self._rows(sql, params):
                key = row.get("metric_id")
                stamp = row.get("period_ms")
                if not isinstance(key, str) or key not in data:
                    raise HistoryError("Unexpected metric in calendar aggregate")
                if type(stamp) is not int or stamp not in expected or stamp in data[key]:
                    raise HistoryError("Unexpected or duplicate calendar aggregate")
                duration = (expected[stamp] - stamp) / 1000
                expected_count = (expected[stamp] - stamp) // step
                count, valid_count = row.get("buckets"), row.get("valid_buckets")
                covered = _numeric(row.get("coverage_seconds"))
                value = _numeric(row.get("value"))
                if (
                    type(count) is not int or type(valid_count) is not int
                    or not 0 <= valid_count <= count <= expected_count
                    or covered is None or not 0 <= covered <= valid_count * step / 1000 + 0.000001
                    or (valid_count == 0 and (value is not None or covered != 0))
                    or (valid_count > 0 and covered <= 0)
                ):
                    raise HistoryError("Invalid calendar aggregate coverage or count")
                ratio = min(1.0, covered / duration)
                complete = valid_count == expected_count and ratio >= 1 - 1e-9 and value is not None
                quality = "aggregate_complete" if complete else "partial_gap" if covered else "gap"
                if not complete and not request.allow_partial:
                    value = None
                data[key][stamp] = (value, quality, ratio)
        result: dict[str, PointSeries] = {}
        for metric in metrics:
            values = [data[metric.metric_id].get(a, (None, "missing", None)) for a, _ in periods]
            result[metric.metric_id] = {
                "resolution": resolution, "step_ms": None, "unit": self._series_unit(metric, request.statistic),
                "statistic": request.statistic,
                "points": [[a, row[0]] for (a, _), row in zip(periods, values, strict=True)],
                "quality": [row[1] for row in values],
                "coverage": [row[2] for row in values],
                "period_ends_ms": [b for _, b in periods],
            }
        return result

    async def _fetch_group(
        self, request: SeriesRequest, table: str, resolution: str, metrics: Sequence[Metric]
    ) -> dict[str, PointSeries]:
        start, end = request.bounds(resolution)
        step = STEPS[resolution]
        metric_ids = [metric.metric_id for metric in metrics]
        data: dict[str, dict[int, tuple[int | float | None, str, float | None]]] = {
            key: {} for key in metric_ids
        }
        hold = request.fill == "hold"
        last_values: dict[str, dict[int, int | float | None]] = {key: {} for key in metric_ids}
        seeds: dict[str, int | float | None] = {}
        if hold and start < end:
            sql, params = _sample_sql(
                table, metrics, start, end, resolution, request.statistic, hold=True, seed=True
            )
            for row in await self._rows(sql, params):
                key = row.get("metric_id")
                if not isinstance(key, str) or key not in data or key in seeds:
                    raise HistoryError("Unexpected or duplicate state hold seed")
                seeds[key] = _numeric(row.get("seed_value"))
            if set(seeds) != set(metric_ids):
                raise HistoryError("Incomplete state hold seed response")
        window = (ROW_LIMIT // len(metrics)) * step
        cursor = start
        while cursor < end:
            limit = min(cursor + window, end)
            if request.source == "samples":
                sql, params = _sample_sql(
                    table, metrics, cursor, limit, resolution, request.statistic, hold=hold
                )
            else:
                sql, params = _series_sql(table, request.statistic, metric_ids, cursor, limit)
            for row in await self._rows(sql, params):
                key = row.get("metric_id")
                if not isinstance(key, str) or key not in data:
                    raise HistoryError("Unexpected metric in historical result")
                stamp = _row_time(row)
                if not cursor <= stamp < limit or stamp % step:
                    raise HistoryError("Unexpected logical bucket in historical result")
                if stamp in data[key]:
                    raise HistoryError("Unexpected duplicate logical bucket")
                data[key][stamp] = (
                    _as_raw_sample(row, request.statistic, hold) if request.source == "samples"
                    else _as_point(row, request.allow_partial)
                )
                if hold:
                    if "last_value" not in row:
                        raise HistoryError("Incomplete state hold evidence")
                    last_values[key][stamp] = _numeric(row["last_value"])
            cursor = limit
        result: dict[str, PointSeries] = {}
        for metric in metrics:
            points: list[list[int | float | None]] = []
            qualities: list[str] = []
            coverage: list[float | None] = []
            held = seeds.get(metric.metric_id)
            for stamp in range(start, end, step):
                point = data[metric.metric_id].get(stamp)
                if point is not None:
                    value, quality, ratio = point
                    if hold:
                        held = last_values[metric.metric_id][stamp]
                elif hold and held is not None:
                    value, quality, ratio = held, "held_state", None
                else:
                    value, quality, ratio = None, "missing", None
                points.append([stamp, value])
                qualities.append(quality)
                coverage.append(ratio)
            result[metric.metric_id] = {
                "resolution": resolution, "step_ms": step, "unit": self._series_unit(metric, request.statistic),
                "statistic": request.statistic, "points": points,
                "quality": qualities, "coverage": coverage,
            }
        return result

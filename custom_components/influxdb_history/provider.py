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
from typing import TypedDict

QUARTER_MS = 900_000
HOUR_MS = 3_600_000
MINUTE_MS = 60_000
ROW_LIMIT = 500
MAX_METRICS = 12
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
STEPS = {"1m": MINUTE_MS, "15m": QUARTER_MS, "1h": HOUR_MS}
RAW_TABLE = re.compile(r"sensor(?:__[a-z0-9_]+)?\Z")

Row = Mapping[str, object]
Parameters = dict[str, str | int | float]
Query = Callable[[str, Parameters], Awaitable[Sequence[Row]]]
ReadPermission = Callable[[str], bool]


class HistoryError(ValueError):
    """A rejected or incomplete historical-data request."""


class PointSeries(TypedDict):
    resolution: str
    step_ms: int
    unit: str | None
    statistic: str
    points: list[list[int | float | None]]
    quality: list[str]
    coverage: list[float | None]


class SeriesResult(TypedDict):
    series: dict[str, PointSeries]


def _ceil(value: int, step: int) -> int:
    return -(-value // step) * step


def _bounds(start_ms: int, end_ms: int, resolution: str) -> tuple[int, int]:
    step = STEPS[resolution]
    start = _ceil(start_ms, step)
    # Raw sample peaks include only completed minutes within the request.
    end = end_ms // step * step if resolution == "1m" else _ceil(end_ms, step)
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
    ) -> SeriesRequest:
        if (
            isinstance(metric_ids, (str, bytes))
            or not 1 <= len(metric_ids) <= MAX_METRICS
            or any(not isinstance(key, str) or not METRIC_ID.fullmatch(key)
                   for key in metric_ids)
            or len(set(metric_ids)) != len(metric_ids)
        ):
            raise HistoryError("Invalid or duplicate metric IDs")
        if (
            type(start_ms) is not int
            or type(end_ms) is not int
            or not 0 <= start_ms < end_ms <= MAX_TIMESTAMP_MS
            or end_ms - start_ms > MAX_POINTS * HOUR_MS
        ):
            raise HistoryError("Invalid or excessive historical range")
        if resolution not in {"auto", *STEPS}:
            raise HistoryError("Unsupported resolution")
        if statistic not in GAUGE_STATS | COUNTER_STATS:
            raise HistoryError("Unsupported statistic")
        if type(max_points) is not int or not 1 <= max_points <= MAX_POINTS:
            raise HistoryError("Invalid point budget")
        if type(allow_partial) is not bool:
            raise HistoryError("Invalid partial-coverage policy")
        if resolution == "1m" and (statistic != "max" or allow_partial):
            raise HistoryError("Raw one-minute resolution requires max and no duration-coverage policy")
        if resolution in STEPS:
            step = STEPS[resolution]
            start, end = _bounds(start_ms, end_ms, resolution)
            if (end - start) // step > max_points:
                raise HistoryError("Requested range exceeds the point budget")
        return cls(tuple(sorted(metric_ids)), start_ms, end_ms, resolution,
                   statistic, max_points, allow_partial)

    def bounds(self, resolution: str) -> tuple[int, int]:
        """Return the aligned, half-open range of logical bucket timestamps."""
        return _bounds(self.start_ms, self.end_ms, resolution)

    def point_count(self, resolution: str) -> int:
        start, end = self.bounds(resolution)
        return (end - start) // STEPS[resolution]


@dataclass(frozen=True, slots=True)
class RawGauge:
    """Trusted, unit-specific single-source numeric measurement identity."""

    table: str
    entity: str
    unit: str
    minimum: int | float | None
    maximum: int | float | None

    @classmethod
    def from_row(cls, row: Row, primary: str, fallback: str) -> RawGauge | None:
        table = row.get("source_table")
        entity = row.get("primary_entity")
        unit = row.get("unit_of_measurement")
        if (
            row.get("profile") != "gauge"
            or fallback
            or not primary.startswith("sensor.")
            or not isinstance(entity, str)
            or primary != "sensor." + entity
            or not isinstance(table, str)
            or len(table) > 120
            or not RAW_TABLE.fullmatch(table)
            or row.get("value_field") != "value"
            or row.get("state_class") != "measurement"
            or not isinstance(unit, str)
            or unit in ("", "none")
        ):
            return None
        try:
            minimum = _numeric(row.get("min_valid"))
            maximum = _numeric(row.get("max_valid"))
        except HistoryError:
            return None
        if minimum is not None and maximum is not None and minimum > maximum:
            return None
        return cls(table, entity, unit, minimum, maximum)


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
    raw: RawGauge | None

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
            or profile not in GAUGE_PROFILES | COUNTER_PROFILES
            or (profile == "gauge_fallback" and not fallback)
            or (unit is not None and not isinstance(unit, str))
        ):
            raise HistoryError("Metric registry definition is unsupported or invalid")
        family = "gauge" if profile in GAUGE_PROFILES else "counter"
        tables = []
        for resolution in ("15m", "1h"):
            enabled = row.get("rollup_" + resolution)
            table = row.get("output_table_" + resolution)
            if type(enabled) is not bool:
                raise HistoryError("Invalid metric registry rollup setting")
            if not enabled:
                tables.append("")
                continue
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
                   RawGauge.from_row(row, primary, fallback))

    def table(self, resolution: str) -> str:
        if resolution == "1m":
            if self.raw is None:
                raise HistoryError("Unsupported raw measurement source")
            return self.raw.table
        return self.table_15m if resolution == "15m" else self.table_1h

    def authorize(self, can_read: ReadPermission) -> None:
        if not can_read(self.primary) or (self.fallback and not can_read(self.fallback)):
            raise HistoryError("Insufficient entity read permission")

    def select_resolution(self, request: SeriesRequest) -> str:
        if request.resolution == "1m":
            if self.raw is None:
                raise HistoryError("Raw sample peaks require a validated single-source measurement gauge")
            return "1m"
        allowed = GAUGE_STATS if self.profile in GAUGE_PROFILES else COUNTER_STATS
        if request.statistic not in allowed:
            raise HistoryError("Requested statistic is unsupported for this metric profile")
        if request.allow_partial and self.profile in COUNTER_PROFILES:
            raise HistoryError("Counter statistics do not allow partial coverage")
        resolutions = ("15m", "1h") if request.resolution == "auto" else (request.resolution,)
        for resolution in resolutions:
            if self.table(resolution) and request.point_count(resolution) <= request.max_points:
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
        "rollup_15m,rollup_1h,output_table_15m,output_table_1h,"
        "ROW_NUMBER() OVER (PARTITION BY metric_id ORDER BY time DESC) AS rn "
        "FROM ha_rollup_metric_registry WHERE metric_id IN (" + placeholders + ")) "
        "SELECT metric_id,primary_status_entity,fallback_status_entity,profile,"
        "unit_of_measurement,enabled,rollup_15m,rollup_1h,output_table_15m,"
        "output_table_1h,primary_entity,source_table,value_field,state_class,"
        "min_valid,max_valid FROM ranked WHERE rn=1"
    )
    return sql, params


def _raw_peak_sql(
    table: str, metrics: Sequence[Metric], start_ms: int, end_ms: int
) -> tuple[str, Parameters]:
    """Return observed sample maxima without claiming duration coverage."""
    params: Parameters = {
        "start_iso": datetime.fromtimestamp(start_ms / 1000, timezone.utc).isoformat(),
        "end_iso": datetime.fromtimestamp(end_ms / 1000, timezone.utc).isoformat(),
    }
    queries: list[str] = []
    for index, metric in enumerate(metrics):
        source = metric.raw
        if source is None or source.table != table:
            raise HistoryError("Invalid raw measurement source")
        params[f"metric{index}"] = metric.metric_id
        params[f"source{index}"] = source.entity
        params[f"unit{index}"] = source.unit
        filters = [
            f"entity_id=$source{index}",
            "domain='sensor'",
            "state_class='measurement'",
            f"unit_of_measurement=$unit{index}",
            "time >= CAST($start_iso AS TIMESTAMP)",
            "time < CAST($end_iso AS TIMESTAMP)",
            "value IS NOT NULL",
        ]
        if source.minimum is not None:
            params[f"minimum{index}"] = source.minimum
            filters.append(f"value >= $minimum{index}")
        if source.maximum is not None:
            params[f"maximum{index}"] = source.maximum
            filters.append(f"value <= $maximum{index}")
        queries.append(
            f"SELECT $metric{index} AS metric_id, "
            "CAST(date_bin(INTERVAL '1 minute', time) AS BIGINT) AS bucket_start_ns, "
            "MAX(value) AS value, COUNT(value) AS samples "
            f"FROM {table} WHERE " + " AND ".join(filters)
            + " GROUP BY date_bin(INTERVAL '1 minute', time)"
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


def _as_raw_peak(row: Row) -> tuple[int | float | None, str, float | None]:
    samples = row.get("samples")
    value = _numeric(row.get("value"))
    if type(samples) is not int or samples <= 0 or value is None:
        raise HistoryError("Invalid raw sample peak")
    return value, "observed_peak", None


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
            groups[(metric.table(resolution), resolution)].append(metric)
        series: dict[str, PointSeries] = {}
        for (table, resolution), metrics in groups.items():
            series.update(await self._fetch_group(request, table, resolution, metrics))
        # For automatic requests, a missing leading fine-resolution bucket can
        # mean the requested history predates the short-term backfill. Prefer
        # the existing hourly evidence if it covers the left boundary; do not
        # fill missing individual fine buckets using different resolutions.
        if request.resolution == "auto":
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

    async def _fetch_group(
        self, request: SeriesRequest, table: str, resolution: str, metrics: Sequence[Metric]
    ) -> dict[str, PointSeries]:
        start, end = request.bounds(resolution)
        step = STEPS[resolution]
        metric_ids = [metric.metric_id for metric in metrics]
        data: dict[str, dict[int, tuple[int | float | None, str, float | None]]] = {
            key: {} for key in metric_ids
        }
        window = (ROW_LIMIT // len(metrics)) * step
        cursor = start
        while cursor < end:
            limit = min(cursor + window, end)
            if resolution == "1m":
                sql, params = _raw_peak_sql(table, metrics, cursor, limit)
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
                    _as_raw_peak(row) if resolution == "1m"
                    else _as_point(row, request.allow_partial)
                )
            cursor = limit
        result: dict[str, PointSeries] = {}
        for metric in metrics:
            points: list[list[int | float | None]] = []
            qualities: list[str] = []
            coverage: list[float | None] = []
            for stamp in range(start, end, step):
                value, quality, ratio = data[metric.metric_id].get(stamp, (None, "missing", None))
                points.append([stamp, value])
                qualities.append(quality)
                coverage.append(ratio)
            result[metric.metric_id] = {
                "resolution": resolution, "step_ms": step, "unit": metric.unit,
                "statistic": request.statistic, "points": points,
                "quality": qualities, "coverage": coverage,
            }
        return result

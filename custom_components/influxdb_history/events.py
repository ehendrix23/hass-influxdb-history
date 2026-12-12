"""Read the canonical sparse event and availability lanes."""
from __future__ import annotations

from collections.abc import Sequence, Mapping
from itertools import groupby
import math

EVENT_PROFILES = frozenset({"event", "event_field", "binary_state"})
EVENT_PAGE_SIZE = 500
MAX_EVENT_ROWS = 12_000


def event_sql(
    table: str, metric_id: str, profile: str, start_ms: int, end_ms: int,
    *, seed: bool = False, cursor: tuple[int, str] | None = None,
) -> tuple[str, dict[str, str | int]]:
    """Build a bounded revision-aware query over the registry-owned table."""
    value_kind = "attribute" if profile == "event_field" else "state"
    params: dict[str, str | int] = {
        "metric0": metric_id, "start_ms": start_ms, "kind": value_kind,
        "snapshot": value_kind + "_snapshot",
    }
    fields = "metric_id,event_time_ns,event_kind,value_text,value_num"
    lanes = "event_kind IN ($kind,$snapshot,'availability','availability_snapshot')"
    if seed:
        sql = (
            f"SELECT {fields} FROM (SELECT {fields},ROW_NUMBER() OVER ("
            "PARTITION BY metric_id,CASE WHEN event_kind IN ('availability','availability_snapshot') "
            "THEN 'availability' ELSE 'value' END ORDER BY event_time_ns DESC,"
            "CASE WHEN event_kind IN ('availability_snapshot',$snapshot) THEN 0 ELSE 1 END DESC,"
            f"time DESC) AS seed_rank FROM {table} WHERE metric_id=$metric0 AND "
            f"{lanes} AND event_time_ns < CAST($start_ms AS BIGINT)*1000000) WHERE seed_rank=1"
        )
    else:
        params["end_ms"] = end_ms
        where = (
            f"metric_id=$metric0 AND {lanes} AND event_time_ns >= CAST($start_ms AS BIGINT)*1000000 "
            "AND event_time_ns < CAST($end_ms AS BIGINT)*1000000"
        )
        if cursor is not None:
            params["cursor_ns"], params["cursor_kind"] = cursor
            where += " AND (event_time_ns > CAST($cursor_ns AS BIGINT) OR (event_time_ns = CAST($cursor_ns AS BIGINT) AND event_kind > $cursor_kind))"
        sql = (
            f"SELECT {fields} FROM (SELECT {fields},ROW_NUMBER() OVER ("
            "PARTITION BY metric_id,event_kind,event_time_ns ORDER BY time DESC) AS revision_rank "
            f"FROM {table} WHERE {where}) WHERE revision_rank=1 "
            f"ORDER BY event_time_ns,event_kind LIMIT {EVENT_PAGE_SIZE}"
        )
    return sql, params


def event_key(row: Mapping[str, object], metric_id: str, profile: str) -> tuple[int, str]:
    """Validate event identity, logical timestamp and lane."""
    kind = row.get("event_kind")
    stamp = row.get("event_time_ns")
    value_kind = "attribute" if profile == "event_field" else "state"
    if (
        row.get("metric_id") != metric_id
        or type(stamp) is not int or stamp < 0 or stamp % 1_000_000
        or kind not in (value_kind, value_kind + "_snapshot", "availability", "availability_snapshot")
    ):
        raise ValueError("Invalid historical event identity")
    return stamp, kind


def _label(row: Mapping[str, object]) -> str | None:
    text = row.get("value_text")
    number = row.get("value_num")
    if text is not None and number is not None:
        raise ValueError("Historical event has ambiguous value")
    if text is not None:
        if not isinstance(text, str):
            raise ValueError("Invalid historical event value")
        return text
    if number is not None:
        if type(number) not in (int, float) or not math.isfinite(number):
            raise ValueError("Invalid numeric historical event")
        return str(number)
    raise ValueError("Historical event has no value")


def state_timeline(
    seed: Sequence[Mapping[str, object]], events: Sequence[Mapping[str, object]],
    metric_id: str, profile: str, start_ms: int, end_ms: int, max_points: int,
) -> tuple[list[list[int | str | None]], list[str]]:
    """Combine independent value and availability evidence into a state trace.

    Initial and recovery state is determined by the event capture contract.
    Missing evidence is not a value; no observation is extrapolated past the
    requested end or across an explicit unavailable interval.
    """
    available: str | None = None
    value: str | None = None
    seed_lanes: set[str] = set()

    def apply(row: Mapping[str, object]) -> None:
        nonlocal value, available
        label = _label(row)
        if str(row["event_kind"]).startswith("availability"):
            if label not in ("available", "unknown", "unavailable"):
                raise ValueError("Invalid historical availability state")
            available = label
        else:
            value = None if label in ("unknown", "unavailable", "") else label

    def visible() -> str | None:
        return value if available == "available" else None

    def quality(snapshot: bool) -> str:
        if visible() is not None:
            return "state_snapshot" if snapshot else "state_transition"
        return "unavailable" if available in ("unknown", "unavailable") or (
            available == "available" and value is None
        ) else "missing"

    for row in seed:
        stamp, kind = event_key(row, metric_id, profile)
        lane = "availability" if kind.startswith("availability") else "value"
        if stamp >= start_ms * 1_000_000 or lane in seed_lanes:
            raise ValueError("Unexpected or duplicate historical event seed")
        seed_lanes.add(lane)
        apply(row)
    points: list[list[int | str | None]] = [[start_ms, visible()]]
    qualities = [quality(True)]
    keyed = []
    seen: set[tuple[int, str]] = set()
    for row in events:
        key = event_key(row, metric_id, profile)
        if not start_ms * 1_000_000 <= key[0] < end_ms * 1_000_000:
            raise ValueError("Historical event lies outside requested range")
        if key in seen:
            raise ValueError("Unexpected duplicate logical event")
        seen.add(key)
        keyed.append((key, row))
    # At an identical logical timestamp, a real transition supersedes a
    # snapshot in the same lane. Publish just one combined state per stamp.
    keyed.sort(key=lambda item: (item[0][0], not item[0][1].endswith("_snapshot"), item[0][1]))
    for stamp_ns, same_time in groupby(keyed, key=lambda item: item[0][0]):
        for _, row in same_time:
            apply(row)
        stamp = stamp_ns // 1_000_000
        new = visible()
        q = quality(False)
        if stamp == start_ms:
            points[0][1] = new
            qualities[0] = quality(True)
        elif new != points[-1][1] or (new is None and q != qualities[-1]):
            points.append([stamp, new])
            qualities.append(q)
            if len(points) > max_points:
                raise ValueError("State timeline exceeds the point budget")
    return points, qualities

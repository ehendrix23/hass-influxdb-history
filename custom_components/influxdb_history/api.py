"""Shared authenticated request schema for WebSocket and service callers."""
from __future__ import annotations

import voluptuous as vol

from .provider import RESOLUTIONS, SeriesRequest

QUERY_FIELDS = {
    vol.Required("metric_ids"): [str],
    vol.Required("start_ms"): int,
    vol.Required("end_ms"): int,
    vol.Optional("resolution", default="auto"): vol.In(RESOLUTIONS),
    vol.Optional("statistic", default="mean"): str,
    vol.Optional("max_points", default=500): int,
    vol.Optional("allow_partial", default=False): bool,
    vol.Optional("source", default="auto"): vol.In(("auto", "samples", "rollup")),
    vol.Optional("fill", default="none"): vol.In(("none", "hold")),
    vol.Optional("time_zone", default="UTC"): str,
}


def query_request(data: dict) -> SeriesRequest:
    """Construct the same bounded request from either HA transport."""
    return SeriesRequest.create(
        data["metric_ids"], data["start_ms"], data["end_ms"],
        resolution=data["resolution"], statistic=data["statistic"],
        max_points=data["max_points"], allow_partial=data["allow_partial"],
        source=data["source"], fill=data["fill"], time_zone=data["time_zone"],
    )

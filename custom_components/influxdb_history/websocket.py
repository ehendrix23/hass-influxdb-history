"""Home Assistant authenticated, entity-permission-aware WebSocket API."""
from __future__ import annotations

import logging

import voluptuous as vol
from homeassistant.auth.permissions.const import POLICY_READ
from homeassistant.components import websocket_api
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError

from .const import DOMAIN
from .provider import HistoryError, HistoryProvider, SeriesRequest

_LOGGER = logging.getLogger(__name__)


@websocket_api.websocket_command(
    {
        vol.Required("type"): f"{DOMAIN}/query",
        vol.Required("metric_ids"): [str],
        vol.Required("start_ms"): int,
        vol.Required("end_ms"): int,
        vol.Optional("resolution", default="auto"): vol.In(("auto", "1m", "15m", "1h")),
        vol.Optional("statistic", default="mean"): str,
        vol.Optional("max_points", default=500): int,
        vol.Optional("allow_partial", default=False): bool,
    }
)
@websocket_api.async_response
async def websocket_query(
    hass: HomeAssistant, connection: websocket_api.ActiveConnection, msg: dict
) -> None:
    """Return bounded, authorized historical data for registered metrics."""
    provider = hass.data.get(DOMAIN)
    if not isinstance(provider, HistoryProvider):
        connection.send_error(msg["id"], websocket_api.ERR_UNKNOWN_ERROR, "InfluxDB History is not configured")
        return
    try:
        request = SeriesRequest.create(
            msg["metric_ids"], msg["start_ms"], msg["end_ms"],
            resolution=msg["resolution"], statistic=msg["statistic"],
            max_points=msg["max_points"],
            allow_partial=msg["allow_partial"],
        )
        data = await provider.get(
            request,
            lambda entity: connection.user.permissions.check_entity(entity, POLICY_READ),
        )
    except HistoryError as err:
        code = websocket_api.ERR_UNAUTHORIZED if "permission" in str(err) else websocket_api.ERR_INVALID_FORMAT
        connection.send_error(msg["id"], code, str(err))
        return
    except (HomeAssistantError, TimeoutError) as err:
        _LOGGER.warning("Historical reader failed (%s)", type(err).__name__)
        connection.send_error(msg["id"], websocket_api.ERR_UNKNOWN_ERROR, "Historical reader unavailable")
        return
    connection.send_result(msg["id"], data)


def register_commands(hass: HomeAssistant) -> None:
    """Register the API once during integration setup."""
    websocket_api.async_register_command(hass, websocket_query)

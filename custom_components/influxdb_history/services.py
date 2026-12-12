"""Response-capable historical data action for HA scripts and tables."""
from __future__ import annotations

import voluptuous as vol
from homeassistant.auth.permissions.const import POLICY_READ
from homeassistant.core import HomeAssistant, ServiceCall, SupportsResponse
from homeassistant.exceptions import HomeAssistantError, Unauthorized

from .api import QUERY_FIELDS, query_request
from .const import DOMAIN
from .provider import HistoryError, HistoryProvider


def register_services(hass: HomeAssistant) -> None:
    """Register a read-only service that preserves the calling user's identity."""

    async def query(call: ServiceCall) -> dict:
        # Do not elevate a service caller to the integration's own credentials.
        # A script/table invocation must carry the initiating HA user context.
        user_id = call.context.user_id
        if user_id is None:
            raise Unauthorized()
        user = await hass.auth.async_get_user(user_id)
        if user is None or not user.is_active:
            raise Unauthorized()
        provider = hass.data.get(DOMAIN)
        if not isinstance(provider, HistoryProvider):
            raise HomeAssistantError("InfluxDB History is not configured")
        try:
            return await provider.get(
                query_request(dict(call.data)),
                lambda entity: user.permissions.check_entity(entity, POLICY_READ),
            )
        except HistoryError as err:
            if "permission" in str(err):
                raise Unauthorized() from err
            raise HomeAssistantError(str(err)) from err

    hass.services.async_register(
        DOMAIN, "query", query,
        schema=vol.Schema(QUERY_FIELDS),
        supports_response=SupportsResponse.ONLY,
    )

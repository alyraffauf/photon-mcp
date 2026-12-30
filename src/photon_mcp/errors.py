"""Public failures carry only information safe for an MCP client."""

import asyncio

from fastmcp.exceptions import ToolError


class PhotonError(ToolError):
    """A configuration, protocol, or service failure."""


class AccessDeniedError(PhotonError):
    """Credentials were rejected or the pairing changed."""


class PreparationCancelledError(asyncio.CancelledError):
    """A call was cancelled before it reached gRPC."""


class RefusedError(PhotonError):
    """Photon definitely did not perform the write."""


class AuthorizationError(RefusedError, AccessDeniedError):
    """Authorization failed before Photon could perform the write."""


class CursorExpiredError(PhotonError):
    """The supplied replay position is no longer available."""


class UncertainError(PhotonError):
    """Delivery may have happened. Do not automatically repeat it."""

    def __init__(self) -> None:
        super().__init__(
            "Delivery uncertain. Check Messages before sending again."
        )

"""FaceMode integration for Pipecat."""

from .exceptions import (
    FaceModeAPIError,
    FaceModeConfigurationError,
    FaceModeError,
    FaceModeNotReadyError,
    FaceModeProtocolError,
)
from .models import (
    DailyRoom,
    IngestionDetails,
    LiveKitRoom,
    Room,
    SessionDetails,
    SessionRequest,
    parse_room,
)
from .service import FaceModeProcessor, FaceModeService, FaceModeVideoService
from .version import __version__

__all__ = [
    "DailyRoom",
    "FaceModeAPIError",
    "FaceModeConfigurationError",
    "FaceModeError",
    "FaceModeNotReadyError",
    "FaceModeProcessor",
    "FaceModeProtocolError",
    "FaceModeService",
    "FaceModeVideoService",
    "IngestionDetails",
    "LiveKitRoom",
    "Room",
    "SessionDetails",
    "SessionRequest",
    "__version__",
    "parse_room",
]

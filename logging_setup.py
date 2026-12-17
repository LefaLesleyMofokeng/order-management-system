import json
import logging
import os
from contextvars import ContextVar
from datetime import datetime, timezone

# The id of the request currently being handled. It travels with the order's events.
request_id_var: ContextVar[str] = ContextVar("request_id", default="-")

EXTRA_FIELDS = (
    "request_id",
    "event_id",
    "event_type",
    "order_id",
    "method",
    "path",
    "status",
    "duration_ms",
    "result",
)


class JsonFormatter(logging.Formatter):
    """Writes each log record as one line of JSON, so it can be searched and filtered."""

    def __init__(self, service: str):
        super().__init__()
        self.service = service

    def format(self, record: logging.LogRecord) -> str:
        data = {
            "time": datetime.fromtimestamp(record.created, timezone.utc).isoformat(),
            "level": record.levelname,
            "service": self.service,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for field in EXTRA_FIELDS:
            if hasattr(record, field):
                data[field] = getattr(record, field)
        if record.exc_info:
            data["error"] = self.formatException(record.exc_info)
        return json.dumps(data)


def configure_logging(service: str) -> None:
    """Log to the console: JSON lines when LOG_FORMAT=json (in Docker), plain text otherwise."""
    root = logging.getLogger()
    if getattr(root, "_shop_logging_configured", False):
        return  # already done: do not add a second handler
    handler = logging.StreamHandler()
    if os.getenv("LOG_FORMAT") == "json":
        handler.setFormatter(JsonFormatter(service))
    else:
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
    root.addHandler(handler)
    root.setLevel(logging.INFO)
    root._shop_logging_configured = True
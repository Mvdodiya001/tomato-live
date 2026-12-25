import json
import logging
import sys
from datetime import UTC, datetime
from typing import Any

REDACTED_KEYS = {
    "password",
    "password_hash",
    "token",
    "access_token",
    "authorization",
    "x-signature",
    "api_key",
    "llm_api_key",
    "model_api_key",
    "meta_api_key",
    "jwt_secret",
    "secret",
}


def redact_sensitive(data: Any) -> Any:
    """Recursively scrub secrets, passwords, tokens, and signatures from log payloads."""
    if isinstance(data, dict):
        return {
            k: "[REDACTED]" if str(k).lower() in REDACTED_KEYS else redact_sensitive(v)
            for k, v in data.items()
        }
    if isinstance(data, list):
        return [redact_sensitive(item) for item in data]
    return data


class JsonLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.now(UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        extra = getattr(record, "extra_fields", None)
        if isinstance(extra, dict):
            payload.update(redact_sensitive(extra))
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def configure_logging(level: str = "INFO") -> None:
    root = logging.getLogger()
    root.setLevel(getattr(logging, level.upper(), logging.INFO))
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonLogFormatter())
    root.handlers = [handler]

"""One-JSON-object-per-line logging, the format Filebeat/Logstash expect.

Usage:
    log = get_logger(__name__)  # from crawler_common.logs
    log.info("job_completed", extra={"job_id": 42, "duration_ms": 120})

The message is the event name; everything passed in ``extra`` becomes a
top-level field.
"""

import json
import logging
import sys
from datetime import UTC, datetime

_RESERVED = set(vars(logging.makeLogRecord({}))) | {"message", "asctime", "taskName", "color_message"}
_context: dict[str, str] = {}


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        doc = {
            "ts": datetime.fromtimestamp(record.created, UTC).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "event": record.getMessage(),
            **_context,
        }
        for key, value in record.__dict__.items():
            if key not in _RESERVED and not key.startswith("_"):
                doc[key] = value
        if record.exc_info:
            doc["error"] = doc.get("error") or repr(record.exc_info[1])
            doc["stack"] = self.formatException(record.exc_info)
        return json.dumps(doc, default=str)


def setup_logging(service: str, version: str, pod: str, level: str = "INFO") -> None:
    _context.update(service=service, version=version, pod=pod)
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(level.upper())
    # Third-party loggers are chatty at INFO; keep their warnings only.
    for noisy in ("aiokafka", "kafka", "httpx", "httpcore", "uvicorn.access"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    for name in ("uvicorn", "uvicorn.error"):
        logging.getLogger(name).handlers = []
        logging.getLogger(name).propagate = True


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)

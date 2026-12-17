"""Logging setup shared by every Lumescope process."""

import logging
import sys

NOISY_LOGGERS = ("httpx", "httpcore")
LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s %(message)s"


def configure_logging(level: str = "INFO") -> None:
    """Send log records to stderr at the given level, replacing prior handlers.

    The httpx and httpcore loggers stay at WARNING: at INFO they print full
    request URLs, which can carry credentials in the query string.
    """
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(logging.Formatter(LOG_FORMAT))
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(level.upper())
    for name in NOISY_LOGGERS:
        logging.getLogger(name).setLevel(logging.WARNING)


def get_logger(name: str) -> logging.Logger:
    """Return the logger for a module, usually called with __name__."""
    return logging.getLogger(name)

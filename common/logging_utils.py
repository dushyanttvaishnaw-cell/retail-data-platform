"""Consistent, structured log lines for every pipeline component."""
import json
import logging
import sys


def get_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.propagate = False
    return logger


def kv(**fields) -> str:
    """Render key=value pairs for log lines, e.g. log.info('loaded %s', kv(rows=10))."""
    return " ".join(f"{k}={json.dumps(v, default=str)}" for k, v in fields.items())

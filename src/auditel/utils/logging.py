"""Logging configuration and utilities."""

import logging

import colorlog


def setup_logging(name: str = "auditel", level: int = logging.INFO) -> logging.Logger:
    """
    Set up colored logging for the application.

    Args:
        name: Logger name
        level: Logging level

    Returns:
        Configured logger instance
    """
    handler = colorlog.StreamHandler()
    handler.setFormatter(
        colorlog.ColoredFormatter(
            "%(log_color)s%(levelname)-8s%(reset)s %(blue)s%(name)s%(reset)s: %(message)s",
            datefmt=None,
            reset=True,
            log_colors={
                "DEBUG": "cyan",
                "INFO": "green",
                "WARNING": "yellow",
                "ERROR": "red",
                "CRITICAL": "red,bg_white",
            },
            secondary_log_colors={},
            style="%",
        )
    )

    logger = colorlog.getLogger(name)
    logger.addHandler(handler)
    logger.setLevel(level)
    return logger

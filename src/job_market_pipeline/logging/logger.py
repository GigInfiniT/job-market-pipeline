import logging
import time


LOG_FORMAT = "%(asctime)s UTC - %(name)s - %(levelname)s - %(message)s"


def init_logging(level: int = logging.INFO) -> None:
    """
    Configure application-wide logging.

    Call this once from the application's entry point (main.py)
    Logs are written to stderr and timestamps use UTC
    """

    # Create stream handler that sends log records to stderr.
    stream_handler = logging.StreamHandler()

    # Create formatter that defines how each log record will appear.
    formatter = logging.Formatter(LOG_FORMAT)

    # Use UTC instead of the machine's local time for log timestamps.
    formatter.converter = time.gmtime

    # Attach the configured formatter to the stream handler.
    stream_handler.setFormatter(formatter)

    # Get the root logger, which acts as the central logger for the application.
    root_logger = logging.getLogger()

    # Set the minimum severity level that the root logger will process.
    root_logger.setLevel(level)

    # Remove any existing handlers to prevent duplicate log output if logging is initialized more than once.
    root_logger.handlers.clear()

    # Attach the configured stream handler to the root logger.
    root_logger.addHandler(stream_handler)


def get_logger(name: str) -> logging.Logger:
    """
    Return a named logger for a module.
    """

    # Return the logger associated with the given name.
    return logging.getLogger(name)

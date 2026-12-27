import logging

_logger = logging.getLogger("grpc-messenger")


def logger() -> logging.Logger:
    return _logger

import logging

_logger = logging.getLogger("grpc-messenger")


def setup_logger() -> None:
    logging.basicConfig(level=logging.DEBUG, format="[%(levelname)s] %(msg)s")
    logging.getLogger("grpc").setLevel(logging.WARNING)


def logger() -> logging.Logger:
    return _logger

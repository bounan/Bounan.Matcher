import logging

import watchtower

from Matcher.config.config import Config

fmt = '%(asctime)s - %(name)s - %(levelname)s - %(message)s'


class NvMathInfoFilter(logging.Filter):
    """Suppress nvmath's per-operation chatter while retaining warnings and errors."""

    def filter(self, record: logging.LogRecord) -> bool:
        # nvmath uses the root logger by default, so its source path identifies it.
        path = record.pathname.replace('\\', '/')
        return record.levelno >= logging.WARNING or '/nvmath/' not in path


def setup_logging() -> None:
    cloudwatch_handler = watchtower.CloudWatchLogHandler(log_group_name=Config.log_group_name,
                                                         create_log_group=False,
                                                         log_stream_name=Config.log_group_name,
                                                         level=Config.log_level,
                                                         send_interval=10)
    formatter = logging.Formatter(fmt)
    cloudwatch_handler.setFormatter(formatter)

    handlers = [logging.StreamHandler(), cloudwatch_handler]
    for handler in handlers:
        handler.addFilter(NvMathInfoFilter())

    logging.basicConfig(level=Config.log_level, format=fmt, handlers=handlers)

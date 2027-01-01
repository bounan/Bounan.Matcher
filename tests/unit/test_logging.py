import logging
import unittest
from unittest.mock import patch

from Matcher import matcher_logger


def record(path: str, level: int) -> logging.LogRecord:
    return logging.LogRecord('root', level, path, 10, 'FFT message', (), None)


class LoggingTests(unittest.TestCase):
    def test_filters_nvmath_info_on_both_handlers(self):
        cloudwatch = logging.NullHandler()
        with patch.object(matcher_logger.watchtower, 'CloudWatchLogHandler', return_value=cloudwatch), \
                patch.object(matcher_logger.logging, 'basicConfig') as configure:
            matcher_logger.setup_logging()

        handlers = configure.call_args.kwargs['handlers']
        self.assertEqual(len(handlers), 2)
        self.assertIs(handlers[1], cloudwatch)
        for handler in handlers:
            for path in ('/venv/lib/nvmath/fft/fft.py', r'C:\venv\Lib\nvmath\fft\fft.py'):
                self.assertFalse(handler.filter(record(path, logging.INFO)))
                self.assertFalse(handler.filter(record(path, logging.DEBUG)))
                self.assertTrue(handler.filter(record(path, logging.WARNING)))
                self.assertTrue(handler.filter(record(path, logging.ERROR)))
            self.assertTrue(handler.filter(record('/app/Matcher/main.py', logging.INFO)))

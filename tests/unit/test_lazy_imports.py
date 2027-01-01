import subprocess
import sys
import unittest


class StartupTests(unittest.TestCase):
    def test_worker_import_defers_audio_stack(self):
        subprocess.run(
            [sys.executable, "-c",
             "import sys; import Matcher.main; "
             "assert 'series_intro_recognizer' not in sys.modules; "
             "assert 'cupy' not in sys.modules"],
            check=True,
        )

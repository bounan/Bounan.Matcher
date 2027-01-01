import math
import unittest
from unittest.mock import patch

from Common.py.models import Interval
from Matcher.scenes_finder import find_scenes as finder


class SceneConfirmationConfigTests(unittest.TestCase):
    @patch.object(finder, '_try_first_episode_cross_match')
    @patch.object(finder, '_get_endings')
    @patch.object(finder, '_get_openings')
    def test_confirmation_count_for_both_scene_types(self, openings, endings, cross):
        missing = Interval(math.nan, math.nan)
        for episodes, expected in [([1, 2], 1), ([1, 2, 3], 2), ([2, 3, 4, 5], 2), ([1, 1, 2], 1)]:
            with self.subTest(episodes=episodes):
                openings.return_value = [missing] * len(episodes)
                endings.return_value = [missing] * len(episodes)
                finder._get_scenes_by_playlists([(object(), 1200.0)] * len(episodes), episodes)
                self.assertEqual(openings.call_args.args[1].min_confirming_episodes, expected)
                self.assertEqual(endings.call_args.args[1].min_confirming_episodes, expected)
                self.assertEqual(endings.call_args.args[1].offset_calculator_max_ignored_trailing_positive_secs, 15)

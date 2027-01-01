import math
import unittest

from series_intro_recognizer.backends.interface import PairOffsets
from series_intro_recognizer.config import Config
from series_intro_recognizer.tp.interval import Interval

from Matcher.scenes_finder.confirmed_recognition import RecordingBackend, filter_unconfirmed


class ConfirmationTests(unittest.TestCase):
    def test_rejects_lone_pair_in_any_position(self):
        intervals = [Interval(0, 90), Interval(10, 100), Interval(20, 110)]
        matches = {0: [(1, intervals[0])], 1: [(0, intervals[1]), (2, intervals[1])],
                   2: [(1, intervals[2])]}
        result = filter_unconfirmed(intervals, matches, [4, 5, 6])
        self.assertTrue(math.isnan(result[0].start))
        self.assertEqual(result[1], intervals[1])
        self.assertTrue(math.isnan(result[2].start))

    def test_requires_consistent_intervals_and_distinct_episodes(self):
        interval = Interval(0, 90)
        matches = {0: [(1, interval), (2, Interval(40, 130)), (3, interval)]}
        result = filter_unconfirmed([interval], matches, [1, 2, 3, 2])
        self.assertTrue(math.isnan(result[0].start))

    def test_two_episode_batch_accepts_one_peer(self):
        intervals = [Interval(0, 90), Interval(30, 120)]
        matches = {0: [(1, intervals[0])], 1: [(0, intervals[1])]}
        self.assertEqual(filter_unconfirmed(intervals, matches, [7, 8]), intervals)

    def test_duplicate_episode_cannot_confirm_itself(self):
        interval = Interval(0, 90)
        result = filter_unconfirmed([interval, interval], {0: [(1, interval)]}, [1, 1])
        self.assertTrue(all(math.isnan(value.start) for value in result))

    def test_records_only_valid_sir_pairs(self):
        class Backend:
            def sample_count(self, audio):
                return 360 * 44100

            def find_pair_offsets(self, *_):
                return PairOffsets((0, 0), (0, 90, 30, 120))

        backend = RecordingBackend(Backend())
        backend.find_pair_offsets(0, None, 1, None, Config())
        self.assertEqual(backend.matches, {0: [(1, Interval(0, 90))], 1: [(0, Interval(30, 120))]})

import math
import unittest
from unittest.mock import patch

from Common.py.models import Interval
from Matcher.scenes_finder import find_scenes as finder
from Matcher.scenes_finder.audio_provider import AudioProvider


class CrossMatchTests(unittest.TestCase):
    def setUp(self):
        self.playlists = [(object(), 1200.0) for _ in range(4)]
        self.missing = Interval(math.nan, math.nan)
        self.openings = [self.missing, Interval(30, 120), Interval(5, 95), Interval(10, 100)]
        self.endings = [self.missing, self.missing, self.missing, self.missing]

    @patch.object(finder, '_get_cross_matches')
    def test_matches_first_tail_to_later_openings(self, cross):
        cross.return_value = [(Interval(1080, 1170), Interval(31, 121)),
                              (Interval(1082, 1172), Interval(6, 96)), None]
        finder._try_first_episode_cross_match(self.playlists, [1, 2, 3, 4], self.openings, self.endings)
        self.assertEqual(self.endings[0], Interval(1081, 1171))
        self.assertEqual(self.openings[1:4], [Interval(31, 121), Interval(6, 96), Interval(10, 100)])
        self.assertTrue(math.isnan(self.openings[0].start))
        cross.assert_called_once()

    @patch.object(finder, '_get_cross_matches')
    @patch.object(finder, '_get_endings')
    @patch.object(finder, '_get_openings')
    def test_three_episodes_confirm_provisional_openings_with_first_tail(self, openings, endings, cross):
        openings.side_effect = [[self.missing] * 3,
                                [self.missing, Interval(0, 90), Interval(5, 95)]]
        endings.return_value = [self.missing] * 3
        cross.return_value = [(Interval(1090, 1180), Interval(0, 90)),
                              (Interval(1091, 1181), Interval(5, 95))]
        scenes = finder._get_scenes_by_playlists(self.playlists[:3], [1, 2, 3])
        self.assertIsNone(scenes[0].opening)
        self.assertEqual(scenes[0].ending, Interval(1090.5, 1180.5))
        self.assertEqual(scenes[1].opening, Interval(0, 90))
        self.assertEqual(scenes[2].opening, Interval(5, 95))
        self.assertEqual([call.args[1].min_confirming_episodes for call in openings.call_args_list], [2, 1])
        cross.assert_called_once_with(self.playlists[:3])

    @patch.object(finder, '_get_cross_matches')
    @patch.object(finder, '_get_openings')
    def test_unconfirmed_candidates_are_never_published_without_agreement(self, openings, cross):
        standard = [self.missing] * 3
        endings = [self.missing] * 3
        openings.return_value = [self.missing, Interval(0, 90), Interval(5, 95)]
        cross.return_value = [(Interval(1090, 1180), Interval(0, 90)),
                              (Interval(990, 1080), Interval(5, 95))]
        finder._try_first_episode_cross_match(self.playlists[:3], [1, 2, 3], standard, endings)
        self.assertTrue(all(math.isnan(value.start) for value in standard + endings))

    @patch.object(finder, '_get_cross_matches')
    @patch.object(finder, '_get_openings')
    def test_uses_confirmed_openings_without_another_sir_pass(self, openings, cross):
        cross.return_value = [None, None]
        standard = [self.missing, Interval(0, 90), Interval(5, 95)]
        finder._try_first_episode_cross_match(self.playlists[:3], [1, 2, 3], standard, [self.missing] * 3)
        openings.assert_not_called()
        cross.assert_called_once_with(self.playlists[:3])

    @patch.object(finder, '_get_cross_matches')
    def test_skips_without_episode_one_or_when_it_has_an_opening(self, cross):
        finder._try_first_episode_cross_match(self.playlists, [2, 3, 4, 5], self.openings, self.endings)
        self.openings[0] = Interval(0, 90)
        finder._try_first_episode_cross_match(self.playlists, [1, 2, 3, 4], self.openings, self.endings)
        cross.assert_not_called()

    @patch.object(finder, '_get_cross_matches')
    def test_requires_two_agreeing_later_openings(self, cross):
        cross.return_value = [(Interval(1080, 1170), Interval(31, 121)),
                              (Interval(1080, 1170), Interval(500, 590)), None]
        finder._try_first_episode_cross_match(self.playlists, [1, 2, 3, 4], self.openings, self.endings)
        self.assertTrue(math.isnan(self.endings[0].start))

    @patch.object(finder, '_get_cross_matches')
    def test_preserves_a_distinct_existing_ending(self, cross):
        self.endings[0] = Interval(950, 1030)
        cross.return_value = [(Interval(1080, 1170), Interval(31, 121)),
                              (Interval(1080, 1170), Interval(6, 96)), None]
        finder._try_first_episode_cross_match(self.playlists, [1, 2, 3, 4], self.openings, self.endings)
        self.assertEqual(self.endings[0], Interval(950, 1030))

    @patch.object(finder, '_get_cross_matches', side_effect=RuntimeError('download failed'))
    def test_failed_fallback_preserves_standard_results(self, _):
        original = list(self.openings)
        with self.assertLogs(finder.logger, level='ERROR'):
            finder._try_first_episode_cross_match(self.playlists, [1, 2, 3, 4], self.openings, self.endings)
        self.assertEqual(self.openings, original)
        self.assertTrue(math.isnan(self.endings[0].start))

    @patch.object(finder, '_get_cross_matches')
    def test_rejects_different_intervals_on_episode_one(self, cross):
        # Both later openings match directly, but different parts of episode 1.
        cross.return_value = [(Interval(1080, 1170), Interval(31, 121)),
                              (Interval(980, 1070), Interval(6, 96)), None]
        finder._try_first_episode_cross_match(self.playlists, [1, 2, 3, 4], self.openings, self.endings)
        self.assertTrue(math.isnan(self.endings[0].start))

    @patch.object(finder, '_get_cross_matches')
    def test_duplicate_episode_numbers_cannot_supply_two_votes(self, cross):
        finder._try_first_episode_cross_match(self.playlists, [1, 2, 2, 2], self.openings, self.endings)
        cross.assert_not_called()

    @patch.object(finder, 'recognise_from_audio_files_with_offsets')
    @patch.object(finder, 'AudioProvider')
    def test_cross_offsets_are_relative_to_each_crop(self, provider, recognise):
        crops = [('tail.wav', 40.0, 360.0), ('head2.wav', 0.0, 360.0), ('head3.wav', 0.0, 360.0)]
        provider.return_value.get_iterator.return_value = iter(crops)
        recognise.side_effect = [[Interval(250, 340), Interval(5, 95)],
                                 [Interval(math.nan, math.nan), Interval(5, 95)]]
        with patch.object(finder, 'tempfile') as temp:
            temp.TemporaryDirectory.return_value.__enter__.return_value = '/tmp'
            matches = finder._get_cross_matches(self.playlists[:3])
        self.assertEqual(matches, [(Interval(1090, 1180), Interval(5, 95)), None])
        self.assertEqual(provider.call_args.args[1], [False, True, True])
        self.assertFalse(provider.call_args.kwargs['delete_files'])
        self.assertEqual([list(call.args[0]) for call in recognise.call_args_list],
                         [[crops[0], crops[1]], [crops[0], crops[2]]])
        self.assertTrue(all(call.args[1].series_window == 1 for call in recognise.call_args_list))


class AudioProviderTests(unittest.TestCase):
    def test_crop_directions_and_durations_are_per_instance(self):
        first = AudioProvider([object(), object()], [False, True], '/tmp')
        second = AudioProvider([object(), object()], True, '/tmp')
        first._truncated_durations_per_episode.append(10)
        self.assertEqual(second._truncated_durations_per_episode, [])
        with self.assertRaises(ValueError):
            AudioProvider([object(), object()], [False], '/tmp')

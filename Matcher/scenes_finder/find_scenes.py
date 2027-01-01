import logging
import math
import tempfile
import warnings
from statistics import median

import m3u8
from m3u8 import M3U8
from series_intro_recognizer.config import Config as SirConfig
from series_intro_recognizer.processors.audio_files import recognise_from_audio_files_with_offsets

from Common.py.models import VideoKey, Interval, Scenes
from Matcher.clients.loanapi_client import get_video
from Matcher.config.config import Config
from Matcher.helpers.not_none import not_none
from Matcher.scenes_finder.audio_provider import AudioProvider

logger = logging.getLogger(__name__)


def find_scenes(my_anime_list_id: int,
                dub: str,
                episodes_to_process: list[int]) -> list[tuple[VideoKey, Scenes]]:
    logger.debug("Processing videos")

    playlists_and_durations = [_get_playlist_and_duration(my_anime_list_id, dub, episode)
                               for episode in episodes_to_process]

    empty_playlist_indexes = [i for i, playlist_and_duration in enumerate(playlists_and_durations)
                              if playlist_and_duration is None]
    non_empty_playlists = [playlist_and_duration
                           for _, playlist_and_duration in enumerate(playlists_and_durations)
                           if playlist_and_duration is not None]
    if len(empty_playlist_indexes) > 0:
        logger.warning(f"Skipping empty episodes: {empty_playlist_indexes}")

    non_empty_episodes = [episode for episode, playlist in zip(episodes_to_process, playlists_and_durations)
                          if playlist is not None]
    found_scenes = (_get_scenes_by_playlists(non_empty_playlists, non_empty_episodes)
                    if len(non_empty_playlists) >= 2
                    else [Scenes(None, None, None) for _ in non_empty_playlists])

    all_scenes: list[Scenes] = list(found_scenes)
    for index in empty_playlist_indexes:
        all_scenes.insert(index, Scenes(None, None, None))

    video_keys = [VideoKey(my_anime_list_id, dub, episode)
                  for episode in episodes_to_process]
    result = list(zip(video_keys, all_scenes))

    return result


def _get_scenes_by_playlists(playlists_and_durations: list[tuple[M3U8, float]],
                             episode_numbers: list[int]) -> list[Scenes]:
    min_confirming_episodes = max(1, min(2, len(set(episode_numbers)) - 1))
    openings = _get_openings(playlists_and_durations, SirConfig(series_window=Config.episodes_to_match,
                                                               min_confirming_episodes=min_confirming_episodes))
    endings = _get_endings(playlists_and_durations, SirConfig(series_window=Config.episodes_to_match,
                                                              min_confirming_episodes=min_confirming_episodes,
                                                              offset_calculator_max_ignored_trailing_positive_secs=15))

    _try_first_episode_cross_match(playlists_and_durations, episode_numbers, openings, endings)

    result = []
    for (_, total_duration), opening, ending in zip(playlists_and_durations, openings, endings):
        scenes = _combine_scenes(opening, ending, total_duration)
        rounded_scenes = _round_scenes(scenes)
        result.append(rounded_scenes)

    return result


def _try_first_episode_cross_match(playlists_and_durations: list[tuple[M3U8, float]],
                                   episode_numbers: list[int],
                                   openings: list[Interval],
                                   endings: list[Interval]) -> None:
    """Match episode 1's tail against later openings when its own opening is missing."""
    if 1 not in episode_numbers or len(openings) != len(episode_numbers) or len(endings) != len(episode_numbers):
        return
    first = episode_numbers.index(1)
    if _valid_or_none(openings[first]) is not None:
        return

    later = list({episode: i for i, episode in enumerate(episode_numbers) if episode > 1}.values())
    if len(later) < 2:
        return

    confirmed = [i for i in later if _valid_or_none(openings[i]) is not None]
    if len(confirmed) >= 2 and _apply_first_episode_cross_match(
        playlists_and_durations, first, confirmed[:max(2, Config.episodes_to_match - 1)], openings, openings, endings
    ):
        return

    if len(confirmed) == len(later):
        return

    # A later opening may have only one peer when episode 1 has its opening at the tail.
    # Keep these weaker results private until two direct tail/head matches confirm them.
    try:
        provisional = _get_openings(playlists_and_durations, SirConfig(series_window=Config.episodes_to_match,
                                                                       min_confirming_episodes=1))
    except Exception:
        logger.exception("Could not obtain cross-match candidates; keeping the standard scene results")
        return
    if len(provisional) != len(openings):
        return

    candidates = [opening if _valid_or_none(opening) is not None else candidate
                  for opening, candidate in zip(openings, provisional)]
    additional = [i for i in later if i not in confirmed and _valid_or_none(candidates[i]) is not None]
    if not additional or len(confirmed) + len(additional) < 2:
        return
    _apply_first_episode_cross_match(playlists_and_durations, first,
                                     (confirmed + additional)[:max(2, Config.episodes_to_match - 1)],
                                     candidates, openings, endings)


def _apply_first_episode_cross_match(playlists_and_durations: list[tuple[M3U8, float]], first: int,
                                     later: list[int], candidates_openings: list[Interval],
                                     openings: list[Interval], endings: list[Interval]) -> bool:
    """Publish only candidates directly confirmed against the same episode-1 tail interval."""

    indices = [first, *later]
    selected = [playlists_and_durations[i] for i in indices]
    try:
        matches = _get_cross_matches(selected)
    except Exception:
        logger.exception("Cross-matching failed; keeping the standard scene results")
        return False
    if len(matches) != len(later):
        return False

    candidates = [(i, pair[0], pair[1]) for i, pair in zip(later, matches)
                  if pair is not None
                  and _valid_or_none(pair[0]) is not None and _valid_or_none(pair[1]) is not None
                  and 0 <= pair[0].start < pair[0].end <= selected[0][1]
                  and 0 <= pair[1].start < pair[1].end <= playlists_and_durations[i][1]
                  and _overlaps(candidates_openings[i], pair[1])]
    # Every candidate comes from a direct episode-1/later-episode comparison.
    # Require mutually consistent intervals on episode 1's timeline.
    agreed: list[tuple[int, Interval, Interval]] = []
    for seed in candidates:
        group = [seed]
        for candidate in candidates:
            if candidate != seed and all(_same_anchor(candidate[1], member[1]) for member in group):
                group.append(candidate)
        if len(group) > len(agreed):
            agreed = group
    if len(agreed) < 2:
        return False

    anchor = Interval(median(pair[1].start for pair in agreed), median(pair[1].end for pair in agreed))
    existing_ending = _valid_or_none(endings[first])
    if existing_ending is not None and not _overlaps(existing_ending, anchor):
        return False

    logger.info("Matched episode 1's ending to %s later openings", len(agreed))
    endings[first] = anchor
    for i, _, opening in agreed:
        openings[i] = opening
    return True


def _overlaps(left: Interval, right: Interval) -> bool:
    overlap = min(left.end, right.end) - max(left.start, right.start)
    return overlap >= 0.5 * min(left.end - left.start, right.end - right.start)


def _same_anchor(left: Interval, right: Interval) -> bool:
    overlap = min(left.end, right.end) - max(left.start, right.start)
    return (abs(left.start - right.start) <= 5 and abs(left.end - right.end) <= 5
            and overlap >= 0.8 * max(left.end - left.start, right.end - right.start))


def _get_cross_matches(playlists_and_durations: list[tuple[M3U8, float]]) -> list[tuple[Interval, Interval] | None]:
    playlists = [playlist for playlist, _ in playlists_and_durations]
    with tempfile.TemporaryDirectory(dir=Config.temp_dir) as temp_dir:
        # Keep the downloaded crops until all direct comparisons have finished.
        provider = AudioProvider(playlists, [False, *([True] * (len(playlists) - 1))],
                                 temp_dir, delete_files=False)
        crops = list(provider.get_iterator())
        if len(crops) != len(playlists):
            return []

        results: list[tuple[Interval, Interval] | None] = []
        for i, crop in enumerate(crops[1:], start=1):
            try:
                raw = recognise_from_audio_files_with_offsets(iter([crops[0], crop]), SirConfig(series_window=1))
            except Exception:
                logger.exception("Direct cross-match failed for crop %s", i)
                results.append(None)
                continue
            if len(raw) != 2 or any(
                not math.isfinite(interval.start) or not math.isfinite(interval.end)
                or not 0 <= interval.start < interval.end <= item[2]
                for interval, item in zip(raw, (crops[0], crop))
            ):
                results.append(None)
                continue
            # SIR returns offsets relative to each crop.
            offset = playlists_and_durations[0][1] - crops[0][2]
            results.append((Interval(raw[0].start + offset, raw[0].end + offset),
                            Interval(raw[1].start, raw[1].end)))
        return results


def _get_playlist_and_duration(my_anime_list_id: int,
                               dub: str,
                               episode: int) -> tuple[m3u8.M3U8, float] | None:
    logger.info(f"Getting playlist for episode {episode}")
    playlists = get_video(my_anime_list_id, dub, episode).playlists

    lowest_quality = min(playlists.keys(), key=lambda quality: int(quality))
    lowest_quality_playlist = playlists[lowest_quality]

    playlist = m3u8.load(lowest_quality_playlist)
    if not playlist.segments:
        logger.warning(f"Skipping episode {episode} because it has no segments")
        return None

    total_duration = sum([not_none(segment.duration) for segment in playlist.segments])
    if total_duration < 2 * Config.seconds_to_match:
        logger.warning(f"Skipping episode {episode} because it's too short ({total_duration}s)")
        return None

    return playlist, total_duration


def _get_openings(playlists_and_durations: list[tuple[M3U8, float]], sir_config: SirConfig) -> list[Interval]:
    playlists = [playlist for playlist, _ in playlists_and_durations]
    with tempfile.TemporaryDirectory(dir=Config.temp_dir) as temp_dir:
        wav_processor = AudioProvider(playlists, True, temp_dir)
        opening_iter = wav_processor.get_iterator()
        lib_openings = recognise_from_audio_files_with_offsets(opening_iter, sir_config)
        openings = [Interval(opening.start, opening.end) for opening in lib_openings]

        truncated_durations = wav_processor.truncated_durations
        fixed_openings: list[Interval] = _fix_openings(openings, playlists_and_durations, truncated_durations)

    return fixed_openings


def _get_endings(playlists_and_durations: list[tuple[M3U8, float]], sir_config: SirConfig) -> list[Interval]:
    playlists = [playlist for playlist, _ in playlists_and_durations]
    with tempfile.TemporaryDirectory(dir=Config.temp_dir) as temp_dir:
        wav_processor = AudioProvider(playlists, False, temp_dir)
        ending_iter = wav_processor.get_iterator()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            lib_endings = recognise_from_audio_files_with_offsets(ending_iter, sir_config)
            endings = [Interval(ending.start, ending.end) for ending in lib_endings]

        truncated_durations = wav_processor.truncated_durations
        fixed_endings: list[Interval] = _fix_endings(endings, playlists_and_durations, truncated_durations)

    return fixed_endings


def _combine_scenes(opening: Interval, ending: Interval, total_duration: float) -> Scenes:
    """
    1. Set field to None if there is no scene.
    2. Extend scenes to the beginning and the end of the video.
    3. Calculate the scene after the ending.
    """
    new_opening = _valid_or_none(opening)
    new_ending = _valid_or_none(ending)

    # Calculate the scene after the ending or extend the ending.
    scene_after_ending = None
    if new_ending is not None:
        if total_duration - new_ending.end > Config.scene_after_opening_threshold_secs:
            scene_after_ending = Interval(new_ending.end, total_duration)
        else:
            new_ending = Interval(new_ending.start, total_duration)

    return Scenes(new_opening,
                  new_ending,
                  _valid_or_none(scene_after_ending))


def _fix_openings(openings: list[Interval],
                  playlists_and_durations: list[tuple[M3U8, float]],
                  truncated_durations: list[float]) -> list[Interval]:
    """
    Fix openings by extending them to the beginning or prolonging them to the median duration.
    """
    fixed_openings: list[Interval] = []
    zipped = list(zip(openings, truncated_durations, playlists_and_durations))
    median_duration = median([opening.end - opening.start for opening, _, _ in zipped])
    for opening, duration, (_, total_duration) in zipped:
        if opening.start < Config.scene_after_opening_threshold_secs:
            # If the beginning of the opening is close to the beginning of the video, extend it.
            fixed_openings.append(Interval(0, opening.end))
        elif abs(total_duration - opening.end) < Config.scene_after_opening_threshold_secs:
            # If the end of the opening is close to the end of the video, extend it to the average duration.
            fixed_openings.append(Interval(opening.start,
                                           opening.start + median_duration))
        else:
            fixed_openings.append(opening)

    return fixed_openings


def _fix_endings(endings: list[Interval],
                 playlists_and_durations: list[tuple[M3U8, float]],
                 truncated_durations: list[float]) -> list[Interval]:
    fixed_endings: list[Interval] = []
    zipped = list(zip(endings, truncated_durations, playlists_and_durations))
    for ending, duration, (_, total_duration) in zipped:
        # Endings are truncated from the beginning, so we need to offset them.
        offset = total_duration - duration
        fixed_endings.append(Interval(ending.start + offset,
                                      ending.end + offset))

    return fixed_endings


def _valid_or_none(scene: Interval | None) -> Interval | None:
    return (scene
            if (scene is not None
                and not math.isnan(scene.start)
                and not math.isnan(scene.end)
                and scene.end - scene.start >= Config.min_scene_length_secs)
            else None)


def _round_scenes(scenes: Scenes) -> Scenes:
    return Scenes(_round_scene(scenes.opening),
                  _round_scene(scenes.ending),
                  _round_scene(scenes.scene_after_ending))


def _round_scene(scene: Interval | None) -> Interval | None:
    return Interval(round(scene.start, 2), round(scene.end, 2)) if scene else None

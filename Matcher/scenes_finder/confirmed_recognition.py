import logging
import math
from collections.abc import Iterator
from typing import Any

import numpy as np
from series_intro_recognizer.backends.interface import CorrelationBackend, PairOffsets
from series_intro_recognizer.config import Config as SirConfig
from series_intro_recognizer.processors.audio_files import recognise_from_audio_files_with_offsets_and_backend
from series_intro_recognizer.services.interval_improver import improve_interval
from series_intro_recognizer.tp.interval import Interval as SirInterval

logger = logging.getLogger(__name__)


def same_anchor(left: SirInterval, right: SirInterval) -> bool:
    overlap = min(left.end, right.end) - max(left.start, right.start)
    return (abs(left.start - right.start) <= 5 and abs(left.end - right.end) <= 5
            and overlap >= 0.8 * max(left.end - left.start, right.end - right.start))


class RecordingBackend[AudioT]:
    """Record SIR's accepted pair intervals during the existing correlation pass."""

    def __init__(self, backend: CorrelationBackend[AudioT]):
        self.backend = backend
        self.matches: dict[int, list[tuple[int, SirInterval]]] = {}

    def prepare_audio(self, audio: np.ndarray[Any, np.dtype[np.float64]]) -> AudioT:
        return self.backend.prepare_audio(audio)

    def sample_count(self, audio: AudioT) -> int:
        return self.backend.sample_count(audio)

    def find_pair_offsets(self, idx1: int, audio1: AudioT, idx2: int, audio2: AudioT,
                          cfg: SirConfig) -> PairOffsets | None:
        result = self.backend.find_pair_offsets(idx1, audio1, idx2, audio2, cfg)
        if result is None:
            return None
        start1, end1, start2, end2 = result.seconds
        intervals = (improve_interval(SirInterval(start1, end1), self.sample_count(audio1) / cfg.rate, cfg),
                     improve_interval(SirInterval(start2, end2), self.sample_count(audio2) / cfg.rate, cfg))
        if all(cfg.min_intro_length_secs <= interval.end - interval.start <= cfg.max_intro_length_secs
               for interval in intervals):
            self.matches.setdefault(idx1, []).append((idx2, intervals[0]))
            self.matches.setdefault(idx2, []).append((idx1, intervals[1]))
        return result

    def finish_series(self) -> None:
        self.backend.finish_series()


def filter_unconfirmed(intervals: list[SirInterval], matches: dict[int, list[tuple[int, SirInterval]]],
                       episode_numbers: list[int]) -> list[SirInterval]:
    # Two-episode batches can only supply one independent peer.
    required = min(2, max(0, len(set(episode_numbers)) - 1))
    result = []
    for index, interval in enumerate(intervals):
        if index >= len(episode_numbers) or not all(map(math.isfinite, (interval.start, interval.end))):
            result.append(SirInterval(math.nan, math.nan))
            continue
        peers = {episode_numbers[peer] for peer, candidate in matches.get(index, [])
                 if 0 <= peer < len(episode_numbers) and episode_numbers[peer] != episode_numbers[index]
                 and same_anchor(interval, candidate)}
        if len(peers) >= required and required > 0:
            result.append(interval)
        else:
            logger.info("Discarding scene for episode %s with %s/%s confirming episodes",
                        episode_numbers[index], len(peers), required)
            result.append(SirInterval(math.nan, math.nan))
    return result


def recognise_confirmed(files: Iterator[tuple[str, float, float]], cfg: SirConfig,
                        episode_numbers: list[int]) -> list[SirInterval]:
    # Import the GPU backend lazily so scene utilities remain usable without CUDA.
    from series_intro_recognizer.backends.cupy.backend import CupyBackend

    backend: RecordingBackend[Any] = RecordingBackend(CupyBackend())
    intervals = recognise_from_audio_files_with_offsets_and_backend(files, cfg, backend)
    return filter_unconfirmed(intervals, backend.matches, episode_numbers)

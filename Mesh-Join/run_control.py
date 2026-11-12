"""
Shared run-time state for the three threads (spec Sec. 6.1).

  mode  : 'both'     - online stream + periodic groups (online first)
          'online'   - online form only, periodic groups are NOT extracted
          'periodic' - periodic groups only, the online stream reader is paused
  speed : 'peak'     - fast online rate; shedding periodic rows to disk allowed
          'non-peak' - slow online rate; processing shed rows allowed

Every thread reads this object; only the command loop writes it.
"""

import threading

from dwh_startup import PEAK_RATE, NON_PEAK_RATE

MODES = ("both", "online", "periodic")
SPEEDS = ("peak", "non-peak")


class RunControl:
    def __init__(self, speed="non-peak", mode="both",
                 peak_rate=PEAK_RATE, non_peak_rate=NON_PEAK_RATE):
        self._lock = threading.Lock()
        self._speed = speed
        self._mode = mode
        self._rates = {"peak": float(peak_rate), "non-peak": float(non_peak_rate)}
        self.stop_event = threading.Event()

    # -- writers (command loop) -----------------------------------------
    def set_mode(self, mode: str) -> None:
        assert mode in MODES
        with self._lock:
            self._mode = mode

    def set_speed(self, speed: str) -> None:
        assert speed in SPEEDS
        with self._lock:
            self._speed = speed

    def set_rate(self, speed: str, rate: float) -> None:
        assert speed in SPEEDS and rate > 0
        with self._lock:
            self._rates[speed] = float(rate)

    def stop(self) -> None:
        self.stop_event.set()

    # -- readers (threads) -----------------------------------------------
    @property
    def mode(self) -> str:
        with self._lock:
            return self._mode

    @property
    def speed(self) -> str:
        with self._lock:
            return self._speed

    @property
    def rate(self) -> float:
        """Current online arrival rate (transactions / second)."""
        with self._lock:
            return self._rates[self._speed]

    def rates(self) -> dict:
        with self._lock:
            return dict(self._rates)

    def online_paused(self) -> bool:
        return self.mode == "periodic"

    def periodic_paused(self) -> bool:
        return self.mode == "online"

    def shedding_allowed(self) -> bool:
        return self.speed == "peak"

    def shed_processing_allowed(self) -> bool:
        return self.speed == "non-peak"

    @property
    def stopped(self) -> bool:
        return self.stop_event.is_set()

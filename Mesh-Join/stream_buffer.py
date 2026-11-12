"""
Thread-safe MESHJOIN stream buffer with two lanes (online first).

One fixed capacity (spec: 1000 transactions) shared by the producer threads
(OnlineThread, PeriodicThread) and the MESHJOIN consumer thread.

Inside the buffer every transaction sits in one of two lanes:
    "online"   - live transactions from the website
    "periodic" - transactions of the hourly physical-store groups

Priority rule (spec Sec. 4.3 / 12): online first, then periodic.
  * CONSUMER side: get_chunk() / get() always drain the online lane before
    the periodic lane, so a periodic transaction is only taken when no online
    transaction is waiting.
  * PRODUCER side: with online_reserve = R, periodic transactions may only
    fill the buffer up to (capacity - R); the last R slots are kept for online
    arrivals so a big periodic group can never lock the website stream out.
    (Default R = 0: one shared limit, exactly as before.)

The lane is read from the transaction itself: periodic_thread tags its rows
{"flag": "periodic"}; anything else (the online CSV rows) is online. It can
also be passed explicitly with offer(..., lane="online"|"periodic").

Public API kept from the single-queue version, so online_thread.py and
periodic_thread.py work unchanged:
    offer(item, timeout=None) -> bool     (False when full / refused)
    get(timeout=None)         -> item | None
    occupancy(), is_full(), capacity, produced, rejected, consumed,
    max_occupancy
New for MESHJOIN:
    get_chunk(max_items=500, timeout=0) -> list   (online first)
    lane_occupancy(lane), stats()
"""

import threading
import time
from collections import deque

ONLINE = "online"
PERIODIC = "periodic"
LANES = (ONLINE, PERIODIC)


def lane_of(item) -> str:
    """Which lane a transaction belongs to."""
    if isinstance(item, dict):
        if str(item.get("flag", "")).strip().lower() == PERIODIC:
            return PERIODIC
        if str(item.get("sales_mode", "")).strip() == "1":   # 1 = physical store
            return PERIODIC
    return ONLINE


class StreamBuffer:
    def __init__(self, capacity: int, online_reserve: int = 0):
        self.capacity = int(capacity)
        if not 0 <= int(online_reserve) < self.capacity:
            raise ValueError("online_reserve must be >= 0 and < capacity")
        self.online_reserve = int(online_reserve)

        self._lock = threading.Lock()
        self._not_full = threading.Condition(self._lock)
        self._not_empty = threading.Condition(self._lock)
        self._q = {ONLINE: deque(), PERIODIC: deque()}

        # per-lane counters (all updated under the lock)
        self.produced_by_lane = {ONLINE: 0, PERIODIC: 0}   # accepted by the buffer
        self.rejected_by_lane = {ONLINE: 0, PERIODIC: 0}   # refused (full / reserved)
        self.consumed_by_lane = {ONLINE: 0, PERIODIC: 0}   # taken by the consumer
        self.max_occupancy = 0                             # high-water mark (total)

    # -- totals, kept under the old attribute names ------------------------
    @property
    def produced(self) -> int:
        return sum(self.produced_by_lane.values())

    @property
    def rejected(self) -> int:
        return sum(self.rejected_by_lane.values())

    @property
    def consumed(self) -> int:
        return sum(self.consumed_by_lane.values())

    # -- internals (call with the lock held) ---------------------------------
    def _total(self) -> int:
        return len(self._q[ONLINE]) + len(self._q[PERIODIC])

    def _has_room(self, lane: str) -> bool:
        limit = self.capacity if lane == ONLINE else self.capacity - self.online_reserve
        return self._total() < limit

    # -- producers -------------------------------------------------------------
    def offer(self, item, timeout=None, lane=None) -> bool:
        """Put a transaction in the buffer.

        timeout=0    never wait (returns False at once if there is no room)
        timeout=None wait until there is room
        timeout=t    wait up to t seconds
        """
        lane = lane or lane_of(item)
        end = None if timeout is None else time.monotonic() + timeout
        with self._not_full:
            while not self._has_room(lane):
                remaining = None if end is None else end - time.monotonic()
                if remaining is not None and remaining <= 0:
                    self.rejected_by_lane[lane] += 1
                    return False
                self._not_full.wait(remaining)
            self._q[lane].append(item)
            self.produced_by_lane[lane] += 1
            total = self._total()
            if total > self.max_occupancy:
                self.max_occupancy = total
            self._not_empty.notify()
            return True

    # -- consumer ----------------------------------------------------------------
    def get_chunk(self, max_items: int = 500, timeout=0) -> list:
        """Take up to max_items transactions, ONLINE FIRST, then periodic.

        Returns whatever is available (possibly fewer than max_items, or []).
        timeout=0 is non-blocking; timeout=t waits up to t seconds for at least
        one transaction; timeout=None waits until one arrives.
        """
        end = None if timeout is None else time.monotonic() + timeout
        with self._not_empty:
            while self._total() == 0:
                remaining = None if end is None else end - time.monotonic()
                if remaining is not None and remaining <= 0:
                    return []
                self._not_empty.wait(remaining)
            out = []
            for lane in LANES:                      # online lane first
                q = self._q[lane]
                while q and len(out) < max_items:
                    out.append(q.popleft())
                    self.consumed_by_lane[lane] += 1
            self._not_full.notify_all()             # producers of both lanes may wait
            return out

    def get(self, timeout=None):
        """Take one transaction (online first), or None on timeout."""
        got = self.get_chunk(1, timeout=timeout)
        return got[0] if got else None

    def drain_lane(self, lane: str) -> list:
        """Remove and return EVERY transaction waiting in one lane.
        Used by load shedding to move the periodic lane to disk."""
        with self._lock:
            q = self._q[lane]
            out = list(q)
            q.clear()
            self.consumed_by_lane[lane] += len(out)
            if out:
                self._not_full.notify_all()
            return out

    def wait_for_data(self, timeout: float) -> bool:
        """Block up to `timeout` seconds until at least one transaction waits."""
        end = time.monotonic() + timeout
        with self._not_empty:
            while self._total() == 0:
                remaining = end - time.monotonic()
                if remaining <= 0:
                    return False
                self._not_empty.wait(remaining)
            return True

    # -- inspection ----------------------------------------------------------------
    def occupancy(self) -> int:
        with self._lock:
            return self._total()

    def lane_occupancy(self, lane: str) -> int:
        with self._lock:
            return len(self._q[lane])

    def is_full(self) -> bool:
        with self._lock:
            return self._total() >= self.capacity

    def stats(self) -> dict:
        """Snapshot for the 'status' command."""
        with self._lock:
            return {
                "count": self._total(),
                "online": len(self._q[ONLINE]),
                "periodic": len(self._q[PERIODIC]),
                "capacity": self.capacity,
                "max_occupancy": self.max_occupancy,
            }

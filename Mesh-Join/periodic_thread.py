"""
PeriodicThread -- the physical-store (periodic interval) form (spec 4.4 / 5.3).

Once every simulated hour (default 60 real seconds) it extracts the next
group of the staging table periodic_sales_data -- the lowest release_group
whose released flag is still 0 -- marks that group released = 1 (so it is
never extracted twice) and loads its transactions, flagged Periodic, into the
MESHJOIN stream buffer.  Group 0 is extracted as soon as the program starts.

  * mode 'online'  : the hour still passes but no group is extracted;
  * stream buffer full : the transaction is held and retried (back-pressure);
    in peak speed MeshJoinThread sheds the crowded periodic lane to disk;
  * on quit, rows of a released group that were not yet put in the stream
    buffer are written to shed_table so that none are lost.
"""

import threading
import time

from dwh_startup import SIMULATED_HOUR_SECONDS, connect
from stream_buffer import PERIODIC

NEXT_GROUP_SQL = "SELECT MIN(release_group) FROM periodic_sales_data WHERE released = 0"
FETCH_GROUP_SQL = ("SELECT transaction_id, customer_id, product_id, quantity, unit_price, "
                   "event_time, sales_mode, release_group FROM periodic_sales_data "
                   "WHERE release_group = %s AND released = 0 ORDER BY event_time")
MARK_SQL = "UPDATE periodic_sales_data SET released = 1 WHERE release_group = %s"


def _log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


class PeriodicThread(threading.Thread):
    def __init__(self, db_cfg, buffer, control, shedder, interval=SIMULATED_HOUR_SECONDS):
        super().__init__(daemon=True, name="PeriodicThread")
        self.db_cfg = db_cfg
        self.buffer = buffer
        self.control = control
        self.shedder = shedder
        self.interval = float(interval)
        self.lock = threading.Lock()
        self.hour = 0
        self.groups = []            # released group numbers
        self.extracted = 0
        self.fed = 0
        self.exhausted = False
        self.feeding = False

    def _extract(self, conn):
        cur = conn.cursor()
        cur.execute(NEXT_GROUP_SQL)
        g = cur.fetchone()[0]
        if g is None:
            cur.close()
            return None, []
        cur.execute(FETCH_GROUP_SQL, (g,))
        rows = cur.fetchall()
        cur.execute(MARK_SQL, (g,))
        conn.commit()
        cur.close()
        return int(g), rows

    def _feed(self, txs: list) -> None:
        """Put one group in the stream buffer with back-pressure."""
        i = 0
        self.feeding = True
        try:
            while i < len(txs) and not self.control.stopped:
                if self.control.periodic_paused():
                    self.control.stop_event.wait(0.2)
                    continue
                if self.buffer.offer(txs[i], timeout=0.2, lane=PERIODIC):
                    i += 1
                    with self.lock:
                        self.fed += 1
        finally:
            self.feeding = False
        if i < len(txs):        # quit in the middle of a group: keep the rest on disk
            n = self.shedder.shed(txs[i:], self.control.speed)
            _log(f"[PeriodicThread] quit: {n} un-fed periodic transactions saved to shed_table")

    def run(self) -> None:
        try:
            conn = connect(self.db_cfg)
        except Exception as exc:
            _log(f"[PeriodicThread] DB connection failed: {exc}")
            return
        next_hour = time.monotonic()            # group 0 at once
        try:
            while not self.control.stopped:
                while time.monotonic() < next_hour and not self.control.stopped:
                    self.control.stop_event.wait(min(0.5, next_hour - time.monotonic()))
                if self.control.stopped:
                    break
                next_hour += self.interval
                with self.lock:
                    hour = self.hour
                    self.hour += 1

                if self.control.periodic_paused():
                    _log(f"[PeriodicThread] hour {hour}: mode 'online' -> no group extracted")
                    continue
                group, rows = self._extract(conn)
                if group is None:
                    self.exhausted = True
                    _log("[PeriodicThread] all 48 periodic groups have been released")
                    break
                txs = [{"transaction_id": r[0], "customer_id": r[1], "product_id": r[2],
                        "quantity": r[3], "unit_price": r[4], "event_time": r[5],
                        "sales_mode": r[6], "release_group": r[7], "flag": "periodic"}
                       for r in rows]
                with self.lock:
                    self.groups.append(group)
                    self.extracted += len(txs)
                _log(f"[PeriodicThread] hour {hour}: extracted group {group} "
                     f"({len(txs)} transactions) from periodic_sales_data")
                self._feed(txs)
        finally:
            conn.close()

    def stats(self) -> dict:
        with self.lock:
            return {"hour": self.hour, "groups": len(self.groups), "extracted": self.extracted,
                    "fed": self.fed, "exhausted": self.exhausted}

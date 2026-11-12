"""
OnlineThread -- reads online_sales_stream.csv and puts the transactions into
the MESHJOIN stream buffer at the current arrival rate (spec Sec. 4.4 / 5.2).

  * the rate comes from RunControl (peak / non-peak, both changeable live);
  * in mode 'periodic' the stream reader is paused;
  * when the stream buffer is full the current transaction is held and
    retried (back-pressure) -- an online transaction is never dropped.
"""

import csv
import threading
import time

from stream_buffer import ONLINE


class OnlineThread(threading.Thread):
    def __init__(self, csv_path: str, buffer, control):
        super().__init__(daemon=True, name="OnlineThread")
        self.csv_path = csv_path
        self.buffer = buffer
        self.control = control
        self.lock = threading.Lock()
        self.emitted = 0
        self.last_tx = ""
        self.exhausted = False

    def run(self) -> None:
        control, buffer = self.control, self.buffer
        pending = None
        next_due = time.monotonic()
        last_rate = control.rate

        with open(self.csv_path, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            while not control.stopped:
                if control.online_paused():
                    control.stop_event.wait(0.2)
                    next_due = time.monotonic()
                    continue

                rate = control.rate
                now = time.monotonic()
                if rate != last_rate or now - next_due > 1.0:
                    # speed switched, or we were stalled: re-anchor, no burst catch-up
                    last_rate, next_due = rate, now
                if now < next_due:
                    time.sleep(min(0.005, next_due - now))
                    continue

                if pending is None:
                    pending = next(reader, None)
                    if pending is None:
                        self.exhausted = True
                        print(f"[{time.strftime('%H:%M:%S')}] [OnlineThread] end of "
                              f"online stream: {self.emitted} transactions sent", flush=True)
                        return
                    pending["flag"] = "online"

                if buffer.offer(pending, timeout=0, lane=ONLINE):
                    with self.lock:
                        self.emitted += 1
                        self.last_tx = pending["transaction_id"]
                    pending = None
                    next_due += 1.0 / rate
                else:
                    time.sleep(0.01)      # stream buffer full: hold and retry

    def stats(self) -> dict:
        with self.lock:
            return {"emitted": self.emitted, "last_tx": self.last_tx,
                    "exhausted": self.exhausted}

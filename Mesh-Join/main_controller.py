"""
main_controller.py -- start the DW load and accept commands (spec Sec. 6 / 9).

  1. asks for host, port, database, user, password (hidden) and the online file
  2. prints the arrival mode, both arrival rates, the length of one simulated
     hour and the stream-buffer limit
  3. starts OnlineThread, PeriodicThread and MeshJoinThread
  4. keeps accepting commands until 'quit'

Commands (type while the program runs):
  online            online form only; periodic groups are not extracted
  periodic          periodic groups only; the online stream reader is paused
  both              both forms; live (online) transactions are taken first
  peak              fast speed; shedding periodic transactions to disk allowed
  non-peak          slow speed; processing shed transactions allowed
  status            mode, speed, stream-buffer count, transactions in H,
                    transactions still on the shed disk
  rate peak N       change the peak arrival rate to N transactions/second
  rate non-peak N   change the non-peak arrival rate
  quit              stop the threads and close the program

Usage:
  python main_controller.py [--speed peak|non-peak] [--mode both|online|periodic]
                            [--peak-rate 80] [--non-peak-rate 10] [--interval 60]
"""

import argparse
import os
import sys
import threading
import time

from dwh_startup import (PEAK_RATE, NON_PEAK_RATE, SIMULATED_HOUR_SECONDS,
                         STREAM_BUFFER_LIMIT, collect_inputs, connect)
from run_control import RunControl, MODES
from stream_buffer import StreamBuffer
from online_thread import OnlineThread
from periodic_thread import PeriodicThread
from meshjoin_thread import MeshJoinThread, CHUNK_SIZE, PARTITION_SIZE, SHED_THRESHOLD

ONLINE_RESERVE = 100   # stream-buffer slots periodic transactions may not take


def _log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def print_status(control, buffer, online, periodic, mj) -> None:
    b = buffer.stats()
    s = mj.stats()
    o = online.stats()
    p = periodic.stats()
    rates = control.rates()
    print("\n=== status ===", flush=True)
    print(f"  mode                 : {control.mode}")
    print(f"  speed                : {control.speed} ({control.rate:g} transactions/s)"
          f"   [peak={rates['peak']:g}/s, non-peak={rates['non-peak']:g}/s]")
    print(f"  stream buffer        : {b['count']}/{b['capacity']}"
          f"  (online {b['online']}, periodic {b['periodic']})")
    print(f"  transactions in H    : {s['in_H']}  (Queue: {s['queue']} chunks)")
    print(f"  still on shed disk   : {mj.shedder.pending()}")
    print(f"  online sent          : {o['emitted']}{'  (stream finished)' if o['exhausted'] else ''}")
    print(f"  periodic             : hour {p['hour']}, {p['groups']}/48 groups extracted, "
          f"{p['extracted']} transactions")
    print(f"  shed to disk         : peak={s['shed']['peak']}  non-peak={s['shed']['non-peak']}")
    print(f"  shed read back       : peak={s['replayed']['peak']}  non-peak={s['replayed']['non-peak']}")
    print(f"  loaded into DW       : live={s['loaded']['live']}  periodic={s['loaded']['periodic']}"
          f"  shed={s['loaded']['shed']}  (unmatched={s['unmatched']})")
    print(f"  MESHJOIN iterations  : {s['iterations']}", flush=True)


def command_loop(control, buffer, online, periodic, mj) -> None:
    print("\nCommands: online | periodic | both | peak | non-peak | status | "
          "rate peak N | rate non-peak N | quit\n", flush=True)
    while not control.stopped:
        try:
            line = input()
        except (EOFError, KeyboardInterrupt):
            line = "quit"
        words = line.strip().lower().split()
        if not words:
            continue
        cmd = words[0]
        if cmd in ("quit", "exit"):
            break
        if cmd in MODES:
            control.set_mode(cmd)
            print(f"  mode -> {cmd}", flush=True)
        elif cmd in ("peak", "non-peak", "nonpeak"):
            speed = "peak" if cmd == "peak" else "non-peak"
            control.set_speed(speed)
            extra = ("shedding periodic transactions allowed" if speed == "peak"
                     else "processing shed transactions allowed")
            print(f"  speed -> {speed} ({control.rate:g} transactions/s); {extra}", flush=True)
        elif cmd == "status":
            print_status(control, buffer, online, periodic, mj)
        elif cmd == "rate" and len(words) == 3 and words[1] in ("peak", "non-peak", "nonpeak"):
            try:
                n = float(words[2])
                if n <= 0:
                    raise ValueError
            except ValueError:
                print("  rate must be a positive number", flush=True)
                continue
            speed = "peak" if words[1] == "peak" else "non-peak"
            control.set_rate(speed, n)
            print(f"  {speed} rate -> {n:g} transactions/s", flush=True)
        else:
            print("  unknown command", flush=True)


def watch_completion(control, buffer, online, periodic, mj) -> None:
    """Announce once when every transaction has reached the DW."""
    while not control.stop_event.wait(2.0):
        if not mj.is_alive():
            _log(f"MeshJoinThread has stopped ({mj.failed!r}). Type 'quit' to close.")
            return
        s = mj.stats()
        if (online.exhausted and periodic.exhausted and not periodic.feeding
                and buffer.occupancy() == 0 and s["queue"] == 0
                and mj.shedder.pending() == 0):
            total = sum(s["loaded"].values())
            _log(f"ALL transactions are in the DW ({total} facts: live={s['loaded']['live']}, "
                 f"periodic={s['loaded']['periodic']}, shed={s['loaded']['shed']}). "
                 f"Type 'quit' to close.")
            return


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description="Near-real-time DW load with MESHJOIN")
    ap.add_argument("--speed", choices=["peak", "non-peak"], default="non-peak",
                    help="stream arrival mode at start (default non-peak)")
    ap.add_argument("--mode", choices=list(MODES), default="both")
    ap.add_argument("--peak-rate", type=float, default=PEAK_RATE)
    ap.add_argument("--non-peak-rate", type=float, default=NON_PEAK_RATE)
    ap.add_argument("--interval", type=float, default=SIMULATED_HOUR_SECONDS,
                    help="real seconds in one simulated hour (default 60)")
    ap.add_argument("--log-every", type=float, default=15.0,
                    help="seconds between MESHJOIN progress lines (0 = off)")
    args = ap.parse_args(argv)

    print("=" * 66)
    print("  Retail DW -- near-real-time + periodic load with MESHJOIN")
    print("=" * 66)
    cfg = collect_inputs()
    if not os.path.isfile(cfg["online_file"]):
        sys.exit(f"online file not found: {cfg['online_file']}")
    try:
        connect(cfg).close()
    except Exception as exc:
        sys.exit(f"cannot connect to MySQL: {exc}")

    control = RunControl(speed=args.speed, mode=args.mode,
                         peak_rate=args.peak_rate, non_peak_rate=args.non_peak_rate)
    print("\n--- settings ---")
    print(f"  stream arrival mode       : {control.speed}")
    print(f"  peak arrival rate         : {args.peak_rate:g} transactions/second")
    print(f"  non-peak arrival rate     : {args.non_peak_rate:g} transactions/second")
    print(f"  one simulated hour        : {args.interval:g} seconds of real time")
    print(f"  stream-buffer limit       : {STREAM_BUFFER_LIMIT} transactions")
    print(f"  chunk w / partition size  : {CHUNK_SIZE} transactions / {PARTITION_SIZE} tuples")
    print(f"  load-shedding threshold   : {SHED_THRESHOLD} transactions in the stream buffer (peak only)")
    print(f"  run mode                  : {control.mode}")
    print(f"  live load                 : direct insert into fact_sales (bonus cache not used)")
    print(f"  online file               : {cfg['online_file']}\n")

    buffer = StreamBuffer(STREAM_BUFFER_LIMIT, online_reserve=ONLINE_RESERVE)
    mj = MeshJoinThread(cfg, buffer, control, log_every=args.log_every)
    online = OnlineThread(cfg["online_file"], buffer, control)
    periodic = PeriodicThread(cfg, buffer, control, mj.shedder, interval=args.interval)

    mj.start()
    mj.ready.wait()
    if mj.failed:
        sys.exit(f"MESHJOIN could not start: {mj.failed}")
    online.start()
    periodic.start()
    _log("OnlineThread, PeriodicThread and MeshJoinThread started")
    threading.Thread(target=watch_completion, args=(control, buffer, online, periodic, mj),
                     daemon=True).start()

    command_loop(control, buffer, online, periodic, mj)

    _log("quit: stopping the producer threads ...")
    control.stop()
    online.join(timeout=5)
    periodic.join(timeout=30)
    _log("draining the stream buffer and the Queue through MESHJOIN ...")
    mj.join(timeout=120)
    print_status(control, buffer, online, periodic, mj)
    mj.shedder.close()
    _log("program closed")


if __name__ == "__main__":
    main()

"""
MeshJoinThread -- MESHJOIN (Polyzotis et al., 2008) + load shedding + DW load.

Components (names used in the report and in the program output):

  Stream buffer   StreamBuffer (stream_buffer.py), limit 1000 transactions,
                  two lanes so online transactions are always taken first.
  Hash table H    multi-map  join attribute -> [transactions].  Two of them,
                  one per pass: H_customer (customer_id) and H_product
                  (product_id).  H holds the ONLY copy of each transaction.
  Queue           FIFO of chunk nodes; each node points at the transactions of
                  one chunk (w = 500) in H.  Oldest chunk at the front.
  Disk buffer     one partition (500 tuples) of each Master Data table, read
                  from MySQL by row_no range on every iteration.  It is a plain
                  list of tuples -- R is never loaded whole and never put in a
                  Python dictionary.
  Master Data R   customer_master and product_master on disk (MySQL).

One iteration (spec Sec. 4.2):
  1. read the next partition of customer R and of product R into the disk
     buffer (cyclic: after the last partition start again at the first);
  2. read up to w = 500 transactions from the stream buffer into H as one
     chunk and append its pointer to the queue.  Priority: online first,
     then periodic, and -- only when there is room left, in non-peak --
     transactions shed to disk earlier;
  3. for every tuple in the disk buffer probe its join attribute in H;
     the customer pass adds the customer attributes, the product pass adds
     product + supplier;
  4. a chunk leaves the queue/H only once it has seen every customer
     partition AND every product partition; its transactions are then
     consolidated (store from the in-memory store list, time, revenue =
     quantity x unit_price) and loaded into the star schema.

Load shedding (spec Sec. 4.3): in peak speed, if the stream buffer is still
crowded at the start of an iteration (MESHJOIN cannot keep up with both
arrival rates) the periodic lane of the stream buffer is written to
shed_table on disk.  Online transactions are never shed.  In non-peak the
shed rows are read back to fill chunks that would otherwise be short.
"""

import datetime as dt
import hashlib
import math
import threading
import time
from collections import deque

from dwh_startup import connect

# ---------------------------------------------------------------
# Settings (spec Sec. 12)
# ---------------------------------------------------------------
PARTITION_SIZE = 500     # Master Data tuples per partition (disk buffer size)
CHUNK_SIZE = 500         # w: transactions taken into H per iteration
SHED_THRESHOLD = 800     # stream-buffer occupancy that means "cannot cope" (peak only)
IDLE_WAIT = 0.2          # seconds to wait for data when nothing is in memory
LOG_EVERY = 15.0         # seconds between MESHJOIN progress lines (0 = off)

# Store list: kept in memory, enrichment done outside MESHJOIN (spec 5.4)
STORES = {
    1: ("Online", "Web"),
    2: ("London Bridge", "London"),
    3: ("Manchester Arndale", "Manchester"),
    4: ("Birmingham Bullring", "Birmingham"),
    5: ("Edinburgh Princes", "Edinburgh"),
}
DOW = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]


def _md5_int(text: str) -> int:
    return int(hashlib.md5(str(text).encode("utf-8")).hexdigest()[:8], 16)


def store_for(transaction_id: str, sales_mode: int) -> int:
    """Spec 5.4.2: online cart -> store 1, store cart -> 2 + (md5 % 4)."""
    if int(sales_mode) == 0:
        return 1
    return 2 + (_md5_int(transaction_id) % 4)


def _log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def _cid(x) -> str:
    """Canonical customer id text: 17850, '17850', '17850.0' -> '17850'."""
    s = str(x).strip()
    if s.endswith(".0") and s[:-2].isdigit():
        s = s[:-2]
    return s


def time_parts(et: dt.datetime) -> tuple:
    """All dim_time columns derived from one event_time (spec Sec. 8)."""
    m = et.month
    if m in (3, 4, 5):
        season = "Spring"
    elif m in (6, 7, 8):
        season = "Summer"
    elif m in (9, 10, 11):
        season = "Fall"
    else:
        season = "Winter"
    wd = et.weekday()
    return (et.strftime("%Y-%m-%d %H:%M:%S"), et.date().isoformat(), et.hour, et.day,
            m, (m - 1) // 3 + 1, et.year, DOW[wd],
            "Weekend" if wd >= 5 else "Weekday", season, "H1" if m <= 6 else "H2")


def parse_time(value) -> dt.datetime:
    if isinstance(value, dt.datetime):
        return value
    s = str(value).strip()[:19]
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return dt.datetime.strptime(s, fmt)
        except ValueError:
            pass
    raise ValueError(f"bad event_time {value!r}")


# ---------------------------------------------------------------
# Load-shedding module: writes / reads shed_table (own connection)
# ---------------------------------------------------------------
class LoadShedder:
    INSERT = ("INSERT INTO shed_table (transaction_id, customer_id, product_id, quantity, "
              "unit_price, event_time, sales_mode, flag, release_group, shed_at, retrieved) "
              "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,NOW(),0)")

    def __init__(self, db_cfg: dict):
        self.conn = connect(db_cfg)
        self.conn.autocommit = True
        self.lock = threading.Lock()
        self.shed_by_speed = {"peak": 0, "non-peak": 0}       # rows written to disk
        self.replayed_by_speed = {"peak": 0, "non-peak": 0}   # rows read back

    def shed(self, txs: list, speed: str) -> int:
        if not txs:
            return 0
        rows = [(t["transaction_id"], int(_cid(t["customer_id"])), t["product_id"],
                 int(t["quantity"]), float(t["unit_price"]), str(t["event_time"])[:19],
                 int(t.get("sales_mode", 1)), "Periodic",
                 int(t.get("release_group") or 0)) for t in txs]
        with self.lock:
            cur = self.conn.cursor()
            cur.executemany(self.INSERT, rows)
            cur.close()
            self.shed_by_speed[speed] += len(rows)
        return len(rows)

    def take(self, n: int, speed: str) -> list:
        """Read back up to n shed rows (oldest first) and mark them retrieved."""
        if n <= 0:
            return []
        with self.lock:
            cur = self.conn.cursor()
            cur.execute("SELECT shed_id, transaction_id, customer_id, product_id, quantity, "
                        "unit_price, event_time, sales_mode FROM shed_table "
                        "WHERE retrieved = 0 ORDER BY shed_id LIMIT %s", (int(n),))
            rows = cur.fetchall()
            if rows:
                ids = ",".join(str(int(r[0])) for r in rows)
                cur.execute(f"UPDATE shed_table SET retrieved = 1 WHERE shed_id IN ({ids})")
            cur.close()
            self.replayed_by_speed[speed] += len(rows)
        return [{"transaction_id": r[1], "customer_id": r[2], "product_id": r[3],
                 "quantity": r[4], "unit_price": r[5], "event_time": r[6],
                 "sales_mode": r[7], "flag": "periodic", "_proc": "shed"} for r in rows]

    def pending(self) -> int:
        """Transactions still on the shed disk (not yet read back)."""
        with self.lock:
            cur = self.conn.cursor()
            cur.execute("SELECT COUNT(*) FROM shed_table WHERE retrieved = 0")
            n = int(cur.fetchone()[0])
            cur.close()
            return n

    def close(self) -> None:
        with self.lock:
            self.conn.close()


# ---------------------------------------------------------------
# DW loader: data consolidation + load into the star schema (Sec. 6.2 / 7)
# ---------------------------------------------------------------
class DWLoader:
    """Inserts missing dimension tuples first, then the fact tuples, in
    batches.  Surrogate keys of dimension tuples already in the DW are cached
    (these are DW keys, not Master Data)."""

    def __init__(self, conn):
        self.conn = conn
        self.cur = conn.cursor()
        self.keys = {"customer": {}, "product": {}, "supplier": {}, "store": {}, "time": {}}
        for dim, sql in [
            ("customer", "SELECT customer_id, customer_key FROM dim_customer"),
            ("product", "SELECT product_id, product_key FROM dim_product"),
            ("supplier", "SELECT supplier_id, supplier_key FROM dim_supplier"),
            ("store", "SELECT store_id, store_key FROM dim_store"),
            ("time", "SELECT event_time, time_key FROM dim_time"),
        ]:
            self.cur.execute(sql)
            for bk, sk in self.cur.fetchall():
                self.keys[dim][str(bk)] = int(sk)

    def _ensure(self, dim: str, new: dict, insert_sql: str, select_sql: str) -> None:
        """new: business_key(str) -> insert tuple.  Insert, then fetch keys."""
        todo = {k: v for k, v in new.items() if k not in self.keys[dim]}
        if not todo:
            return
        self.cur.executemany(insert_sql, list(todo.values()))
        bks = list(todo.keys())
        for i in range(0, len(bks), 1000):
            part = bks[i:i + 1000]
            self.cur.execute(select_sql.format(",".join(["%s"] * len(part))), part)
            for bk, sk in self.cur.fetchall():
                self.keys[dim][str(bk)] = int(sk)

    def load(self, txs: list) -> int:
        """txs: transactions that finished both MESHJOIN passes."""
        if not txs:
            return 0
        cust, prod, sup, store, tim = {}, {}, {}, {}, {}
        for t in txs:
            c, p = t["_cust"], t["_prod"]
            cid = _cid(c[0])
            cust[cid] = (int(cid), *c[1:])
            prod[str(p[0])] = (str(p[0]), p[1], p[2])
            sup[str(p[3])] = (p[3], p[4])
            sid = store_for(t["transaction_id"], t["sales_mode"])
            t["_store"] = sid
            store[str(sid)] = (sid, *STORES[sid])
            tp = time_parts(parse_time(t["event_time"]))
            t["_time"] = tp[0]
            tim[tp[0]] = tp

        self._ensure("customer", cust,
                     "INSERT IGNORE INTO dim_customer (customer_id, gender, age_group, occupation, "
                     "city_category, stay_in_current_city_years, marital_status) "
                     "VALUES (%s,%s,%s,%s,%s,%s,%s)",
                     "SELECT customer_id, customer_key FROM dim_customer WHERE customer_id IN ({})")
        self._ensure("product", prod,
                     "INSERT IGNORE INTO dim_product (product_id, product_name, product_category) "
                     "VALUES (%s,%s,%s)",
                     "SELECT product_id, product_key FROM dim_product WHERE product_id IN ({})")
        self._ensure("supplier", sup,
                     "INSERT IGNORE INTO dim_supplier (supplier_id, supplier_name) VALUES (%s,%s)",
                     "SELECT supplier_id, supplier_key FROM dim_supplier WHERE supplier_id IN ({})")
        self._ensure("store", store,
                     "INSERT IGNORE INTO dim_store (store_id, store_name, city) VALUES (%s,%s,%s)",
                     "SELECT store_id, store_key FROM dim_store WHERE store_id IN ({})")
        self._ensure("time", tim,
                     "INSERT IGNORE INTO dim_time (event_time, full_date, hour_of_day, day_of_month, "
                     "month_no, quarter_no, year_no, day_of_week, day_type, season, half_year) "
                     "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                     "SELECT event_time, time_key FROM dim_time WHERE event_time IN ({})")

        facts = []
        for t in txs:
            qty = int(t["quantity"])
            price = float(t["unit_price"])
            facts.append((
                t["transaction_id"],
                self.keys["customer"][_cid(t["_cust"][0])],
                self.keys["product"][str(t["_prod"][0])],
                self.keys["supplier"][str(t["_prod"][3])],
                self.keys["store"][str(t["_store"])],
                self.keys["time"][t["_time"]],
                qty, round(qty * price, 4),            # SALE = QUANTITY x PRICE -> revenue
                int(t["sales_mode"]), t["_proc"],
            ))
        self.cur.executemany(
            "INSERT INTO fact_sales (transaction_id, customer_key, product_key, supplier_key, "
            "store_key, time_key, quantity, revenue, sales_mode, processing_mode) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", facts)
        self.conn.commit()
        return len(facts)

    def close(self) -> None:
        self.cur.close()


# ---------------------------------------------------------------
# Master Data R on disk, read one partition at a time
# ---------------------------------------------------------------
class MasterRelation:
    def __init__(self, conn, table: str, columns: str):
        self.conn, self.table, self.columns = conn, table, columns
        cur = conn.cursor()
        cur.execute(f"SELECT COUNT(*) FROM {table}")
        self.tuples = int(cur.fetchone()[0])
        cur.close()
        if self.tuples == 0:
            raise RuntimeError(f"{table} is empty -- run prepare_data.py first")
        self.partitions = math.ceil(self.tuples / PARTITION_SIZE)
        self.next_part = 0          # cyclic pointer
        self.current_part = None

    def read_next(self) -> list:
        """Step 1: next partition -> disk buffer (a list of tuples)."""
        k = self.next_part
        lo = k * PARTITION_SIZE + 1
        cur = self.conn.cursor()
        cur.execute(f"SELECT {self.columns} FROM {self.table} "
                    f"WHERE row_no BETWEEN %s AND %s", (lo, lo + PARTITION_SIZE - 1))
        rows = cur.fetchall()
        cur.close()
        self.current_part = k
        self.next_part = (k + 1) % self.partitions
        return rows


class Chunk:
    __slots__ = ("no", "txs", "cust_left", "prod_left")

    def __init__(self, no, txs, n_cust, n_prod):
        self.no, self.txs = no, txs
        self.cust_left, self.prod_left = n_cust, n_prod


# ---------------------------------------------------------------
# The MESHJOIN thread
# ---------------------------------------------------------------
class MeshJoinThread(threading.Thread):
    def __init__(self, db_cfg: dict, buffer, control, log_every: float = LOG_EVERY):
        super().__init__(daemon=True, name="MeshJoinThread")
        self.db_cfg = db_cfg
        self.buffer = buffer
        self.control = control
        self.log_every = log_every
        self.shedder = LoadShedder(db_cfg)
        self.ready = threading.Event()
        self.failed = None

        self.lock = threading.Lock()
        self.H_customer: dict = {}   # customer_id -> [tx, ...]
        self.H_product: dict = {}    # product_id  -> [tx, ...]
        self.queue: deque = deque()  # chunk nodes, oldest at the left
        self.in_H = 0
        self.iterations = 0
        self.chunks = 0
        self.loaded = {"live": 0, "periodic": 0, "shed": 0}
        self.unmatched = 0
        self.disk_buffer = (None, None)
        self.n_cust_parts = self.n_prod_parts = 0

    # -- helpers -------------------------------------------------------------
    @staticmethod
    def _normalise(tx: dict) -> dict:
        mode = int(tx.get("sales_mode", 0))
        proc = tx.get("_proc") or ("periodic" if mode == 1 or tx.get("flag") == "periodic"
                                   else "live")
        return {"transaction_id": str(tx["transaction_id"]),
                "customer_id": _cid(tx["customer_id"]),
                "product_id": str(tx["product_id"]).strip(),
                "quantity": tx["quantity"], "unit_price": tx["unit_price"],
                "event_time": tx["event_time"], "sales_mode": mode,
                "release_group": tx.get("release_group"),
                "_proc": proc, "_cust": None, "_prod": None}

    def _shed_if_overloaded(self) -> None:
        """Load shedding: peak + crowded stream buffer -> periodic lane to disk."""
        if not self.control.shedding_allowed():
            return
        if self.buffer.occupancy() < SHED_THRESHOLD:
            return
        victims = self.buffer.drain_lane("periodic")
        if victims:
            n = self.shedder.shed(victims, "peak")
            _log(f"[MESHJOIN] LOAD SHEDDING: stream buffer crowded in peak -> "
                 f"{n} periodic transactions written to shed_table")

    def _next_chunk(self) -> list:
        """Step 2 source: online first, then periodic, lastly shed rows."""
        txs = self.buffer.get_chunk(CHUNK_SIZE, timeout=0)
        room = CHUNK_SIZE - len(txs)
        if room > 0 and self.control.shed_processing_allowed() and not self.control.stopped:
            txs += self.shedder.take(room, "non-peak")
        return txs

    def _remove_from_H(self, H: dict, key_name: str, chunk: Chunk) -> None:
        for key in {t[key_name] for t in chunk.txs}:
            lst = [t for t in H[key] if t["_chunk"] is not chunk]
            if lst:
                H[key] = lst
            else:
                del H[key]

    # -- one MESHJOIN iteration ------------------------------------------------
    def _iterate(self, cust_R: MasterRelation, prod_R: MasterRelation,
                 loader: DWLoader, new_txs: list) -> None:
        # 1. next partition of each Master Data table -> disk buffer
        cust_buf = cust_R.read_next()
        prod_buf = prod_R.read_next()

        with self.lock:
            self.disk_buffer = (cust_R.current_part, prod_R.current_part)
            # 2. new chunk -> H, pointer -> queue
            if new_txs:
                self.chunks += 1
                chunk = Chunk(self.chunks, [self._normalise(t) for t in new_txs],
                              cust_R.partitions, prod_R.partitions)
                for t in chunk.txs:
                    t["_chunk"] = chunk
                    self.H_customer.setdefault(t["customer_id"], []).append(t)
                    self.H_product.setdefault(t["product_id"], []).append(t)
                self.queue.append(chunk)
                self.in_H += len(chunk.txs)

            # 3. probe every disk-buffer tuple in H
            for row in cust_buf:               # customer pass
                for t in self.H_customer.get(_cid(row[0]), ()):
                    t["_cust"] = row
            for row in prod_buf:               # product pass (product + supplier)
                for t in self.H_product.get(str(row[0]), ()):
                    t["_prod"] = row

            # 4. each chunk has now seen one more partition of each table
            for chunk in self.queue:
                if chunk.cust_left > 0:
                    chunk.cust_left -= 1
                    if chunk.cust_left == 0:
                        self._remove_from_H(self.H_customer, "customer_id", chunk)
                if chunk.prod_left > 0:
                    chunk.prod_left -= 1
                    if chunk.prod_left == 0:
                        self._remove_from_H(self.H_product, "product_id", chunk)
            done = []
            while self.queue and self.queue[0].cust_left == 0 and self.queue[0].prod_left == 0:
                done.append(self.queue.popleft())
            self.iterations += 1

        # output: chunks that completed BOTH passes -> consolidation -> DW
        for chunk in done:
            ok = [t for t in chunk.txs if t["_cust"] is not None and t["_prod"] is not None]
            missing = len(chunk.txs) - len(ok)
            loader.load(ok)
            with self.lock:
                self.in_H -= len(chunk.txs)
                self.unmatched += missing
                for t in ok:
                    self.loaded[t["_proc"]] += 1
            if missing:
                _log(f"[MESHJOIN] chunk {chunk.no}: {missing} transactions found no "
                     f"Master Data tuple (not loaded)")

    # -- thread body ---------------------------------------------------------
    def run(self) -> None:
        try:
            conn = connect(self.db_cfg)
            loader = DWLoader(conn)
            cust_R = MasterRelation(conn, "customer_master",
                                    "customer_id, gender, age_group, occupation, city_category, "
                                    "stay_in_current_city_years, marital_status")
            prod_R = MasterRelation(conn, "product_master",
                                    "product_id, product_name, product_category, "
                                    "supplier_id, supplier_name")
        except Exception as exc:
            self.failed = exc
            _log(f"[MESHJOIN] start-up failed: {exc}")
            self.ready.set()
            return

        self.n_cust_parts, self.n_prod_parts = cust_R.partitions, prod_R.partitions
        _log(f"[MESHJOIN] Master Data R (on disk): customer_master {cust_R.tuples} tuples = "
             f"{cust_R.partitions} partitions; product_master {prod_R.tuples} tuples = "
             f"{prod_R.partitions} partitions (partition = disk buffer = {PARTITION_SIZE} tuples)")
        _log(f"[MESHJOIN] chunk w = {CHUNK_SIZE}; a chunk stays in the Queue for "
             f"{max(cust_R.partitions, prod_R.partitions)} iterations")
        self.ready.set()

        last_log = time.monotonic()
        try:
            while True:
                stopping = self.control.stopped
                if not stopping:
                    self._shed_if_overloaded()

                with self.lock:
                    queue_empty = not self.queue
                if queue_empty:
                    if stopping and self.buffer.occupancy() == 0:
                        break
                    # nothing in memory: wait for the stream (or shed rows) before
                    # spending a disk read on an empty iteration
                    if (self.buffer.occupancy() == 0 and not self.buffer.wait_for_data(IDLE_WAIT)
                            and not (self.control.shed_processing_allowed() and not stopping
                                     and self.shedder.pending() > 0)):
                        continue

                new_txs = self._next_chunk() if not stopping else \
                    self.buffer.get_chunk(CHUNK_SIZE, timeout=0)
                self._iterate(cust_R, prod_R, loader, new_txs)

                if self.log_every and time.monotonic() - last_log >= self.log_every:
                    last_log = time.monotonic()
                    _log("[MESHJOIN] " + self.progress_line())
        except Exception as exc:
            self.failed = exc
            _log(f"[MESHJOIN] ERROR: {exc!r}")
            raise
        finally:
            loader.close()
            conn.close()
            _log(f"[MESHJOIN] stopped. {self.progress_line()}")

    # -- reporting -------------------------------------------------------------
    def stats(self) -> dict:
        with self.lock:
            return {"iterations": self.iterations, "chunks": self.chunks,
                    "in_H": self.in_H, "queue": len(self.queue),
                    "disk_buffer": self.disk_buffer, "loaded": dict(self.loaded),
                    "unmatched": self.unmatched,
                    "shed": dict(self.shedder.shed_by_speed),
                    "replayed": dict(self.shedder.replayed_by_speed)}

    def progress_line(self) -> str:
        s = self.stats()
        b = self.buffer.stats()
        cp, pp = s["disk_buffer"]
        cp = "-" if cp is None else cp + 1
        pp = "-" if pp is None else pp + 1
        return (f"iter={s['iterations']} | Stream buffer {b['count']}/{b['capacity']} | "
                f"Hash table H {s['in_H']} tx | Queue {s['queue']} chunks | "
                f"Disk buffer customer R{cp}/{self.n_cust_parts} product R{pp}/{self.n_prod_parts} | "
                f"loaded live={s['loaded']['live']} periodic={s['loaded']['periodic']} "
                f"shed={s['loaded']['shed']}")

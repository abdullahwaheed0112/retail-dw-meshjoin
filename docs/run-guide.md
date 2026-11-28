# Run guide: details of every step

Paths in this guide are relative to the repository root. Overview and results: [README](../README.md).

DS3003 & DS3004 Practical Project (Fall 2026)

**Dataset:** Chen, D., Sain, S. L., and Guo, K. *Online Retail*. UCI Machine Learning Repository.
<https://archive.ics.uci.edu/dataset/352/online+retail> (downloaded 2026-11-03, file `online_retail.xlsx`).

---

## 0. Requirements

* MySQL 8.0 (tested on 8.0.46). The queries use CTEs, window functions and `ROLLUP` with `GROUPING()`.
* Python 3.10+ with these packages:

```bash
pip install mysql-connector-python pandas numpy openpyxl prompt_toolkit
```

All Python commands below are run from the **`Mesh-Join`** folder (`cd Mesh-Join`), except `run_queries.py`, which lives in `Queries-DW`. Default file paths point to the `Data` and `Create-DW` folders, so no paths need typing.

Every program asks at start-up for **host, port, database name, user name and password** (the password is hidden and never stored in the code), and for the **path of the online file**. Press Enter to keep the default shown in brackets.

## 1. Create the database (Create-DW)

```bash
python setup_db.py
```

This runs `Create-DW/create_dw.sql` against the database you typed (it is created if missing). The script first drops any old copy, including the view `STORE_QUARTERLY_SALES`, the fact table, the dimensions and the working tables. It then creates them again with primary and foreign keys. You can also run it directly with `mysql -u root -p < Create-DW/create_dw.sql` (from the top folder), which uses the database `dwh_project`.

## 2. Prepare the data

```bash
python prepare_data.py --download-date 2026-11-03
```

1. Reads `Data/online_retail.xlsx` (or `--input PATH`) and cleans it in code. A row is kept only if quantity > 0, unit_price > 0 and customer_id is present. Cancellations (`transaction_id` starting with `C`) are dropped. The program prints the count before and after cleaning (**541,909 → 397,884**).
2. Sets `sales_mode` per shopping cart with `int(MD5(transaction_id)[:8],16) % 10`: remainders 0–6 are online, 7–9 are a physical store.
3. Writes the online carts to `Data/online_sales_stream.csv` (278,740 transactions).
4. Builds the Master Data with the deterministic `stable()` rules and loads `customer_master` (4,338 tuples = 9 partitions) and `product_master` (3,665 tuples = 8 partitions). It also writes `Data/customer_master_data.csv`, `product_master_data.csv` and `store_list.csv`.
5. Sorts the store carts by `event_time`, cuts them into 48 groups (smallest 2,482 rows, largest 2,483) and loads them into the staging table `periodic_sales_data` with `released = 0`.
6. Writes `Data/data_note.txt`, which holds the source, the rules and all the counts.

You can pass `--create-db` to run step 1 first in the same program.

## 3. Start the program (Mesh-Join)

```bash
python main_controller.py
```

Options (all optional):

| option | default | meaning |
|---|---|---|
| `--speed peak\|non-peak` | `non-peak` | stream arrival mode at start |
| `--mode both\|online\|periodic` | `both` | run mode at start |
| `--peak-rate N` | 80 | peak arrival rate (transactions/s) |
| `--non-peak-rate N` | 10 | non-peak arrival rate (transactions/s) |
| `--interval S` | 60 | real seconds in one simulated hour |
| `--log-every S` | 15 | seconds between MESHJOIN progress lines (0 = off) |

Before the threads start, the program prints the arrival mode, both rates, how many seconds make one hour, and the stream-buffer limit (1,000). It then starts three threads:

* **OnlineThread** reads the online file (default `Data/online_sales_stream.csv`) and puts transactions into the stream buffer at the current rate.
* **PeriodicThread** runs once every simulated hour. It extracts the next group from `periodic_sales_data` (group 0 at once), sets `released = 1` and loads the group into the stream buffer flagged *Periodic*.
* **MeshJoinThread** runs MESHJOIN and the load-shedding module, and loads the joined result into the DW.

### Commands (type while the program runs)

| command | effect |
|---|---|
| `online` | online form only: periodic groups are not extracted |
| `periodic` | periodic groups only: the online stream reader is paused |
| `both` | both forms; online (live) transactions are taken first |
| `peak` | fast speed; shedding periodic transactions to disk is allowed |
| `non-peak` | slow speed; processing shed transactions is allowed |
| `status` | prints mode, speed, stream-buffer count, transactions in H, transactions still on the shed disk, plus shed and load counters |
| `rate peak N` / `rate non-peak N` | change either arrival rate while running |
| `quit` | stops the producers, drains the stream buffer and the Queue into the DW, then closes |

When everything is in the DW, the program prints `ALL transactions are in the DW (...)` and keeps accepting commands until `quit`.

At 80 transactions/s the 278,740 online transactions take about an hour, and the 48 periodic groups take 48 minutes. For a quick complete load you can use, for example, `python main_controller.py --speed peak --peak-rate 3000 --interval 5`. Then type `non-peak` at the end so that the shed rows are processed.

**Live load:** live (online) join results are inserted **directly into `fact_sales`**. The bonus cache table is not used.

Start each fresh run from steps 1 and 2. `released` flags and loaded facts persist, so re-running only the main program would load the online file a second time.

## 4. MESHJOIN implementation (`meshjoin_thread.py`)

| component | implementation |
|---|---|
| Stream buffer | `StreamBuffer`, limit 1,000. Two lanes so online is always taken first; 100 slots are reserved for online. |
| Hash table H | two multi-maps: `H_customer` (customer_id → transactions) and `H_product` (product_id → transactions). H holds the only copy of each transaction. |
| Queue | FIFO of chunk nodes. Each node points to its chunk's transactions in H (w = 500). |
| Disk buffer | one 500-tuple partition of each Master Data table, read from MySQL by `row_no` range on every iteration. It is a list of tuples: R is never loaded whole and never put in a dictionary. |
| Master Data R | `customer_master` and `product_master` tables on disk, traversed cyclically. |

Each iteration does four things:

1. Reads the next partition of both master tables into the disk buffer.
2. Moves up to 500 transactions from the stream buffer into H and appends the chunk to the Queue. The order is online first, then periodic. Shed rows fill the chunk only in non-peak, and only if there is room.
3. Probes every disk-buffer tuple in H. The customer pass adds customer attributes; the product pass adds product and supplier.
4. Removes a chunk only after it has seen all 9 customer and all 8 product partitions.

Finished transactions are then consolidated: the store comes from the in-memory store list, the time tuple is built from `event_time`, and `revenue = quantity × unit_price`. Missing dimension tuples are inserted first, then the facts.

**Load shedding:** in `peak`, if the stream buffer holds ≥ 800 transactions at the start of an iteration, MESHJOIN cannot keep up. The periodic lane is then written to `shed_table` (transaction, flag `Periodic`, `shed_at`). Online transactions are never shed. In `non-peak`, shed rows are read back (marked `retrieved = 1`) and processed with `processing_mode = 'shed'`.

## 5. Star schema

`fact_sales` (one row = one product in one shopping cart) holds `transaction_id`, `quantity`, `revenue`, `sales_mode` (0 online / 1 store) and `processing_mode` (`live` / `periodic` / `shed`). It has foreign keys to five dimensions:

* `dim_customer`: gender, age_group, occupation, city_category, stay, marital_status
* `dim_product`: product_name, product_category
* `dim_supplier`: supplier_id, supplier_name
* `dim_store`: store_id, store_name, city
* `dim_time`: date, hour, day, month, quarter, year, day of week, weekday/weekend, season, half-year

Each dimension has a surrogate `*_key` and keeps the original id.

## 6. Run the queries (Queries-DW)

```bash
cd Queries-DW
python run_queries.py
```

This runs every statement of `queries.sql` (Q1–Q20; Q20 drops and recreates the view `STORE_QUARTERLY_SALES` and reads it ordered by store name and quarter) and writes the results to `Queries-DW/report_output.txt`. Alternatively, run `mysql -u root -p dwh_project < Queries-DW/queries.sql`. The loaded year is 2011, and the latest six months are 2011-07 to 2011-12 (the data ends on 2011-12-09).

`python verify_counts.py` (in `Mesh-Join`) checks that facts + rows still on the shed disk equal online rows + staging rows.

## 7. Files

```
README.md                    this ReadMe
Create-DW/create_dw.sql      star schema + working tables + view
Mesh-Join/
  dwh_startup.py             settings, start-up prompts, DB connection
  run_control.py             shared mode / speed state for the commands
  step1_read_excel.py        read + clean the xlsx
  step3_master_data.py       Master Data rules (stable())
  prepare_data.py            cleaning, split, Master Data, staging, data note
  setup_db.py                runs Create-DW/create_dw.sql
  stream_buffer.py           stream buffer (two lanes, online first)
  online_thread.py           OnlineThread
  periodic_thread.py         PeriodicThread
  meshjoin_thread.py         MeshJoinThread, load shedding, DW loader
  main_controller.py         start-up, threads, commands
  verify_counts.py           end-to-end count check
Queries-DW/
  queries.sql                Q1..Q20 (one SQL script)
  run_queries.py             runs queries.sql, writes report_output.txt
  report_output.txt          results of the last run
Data/
  online_retail.xlsx         source file (UCI)
  online_sales_stream.csv    online form (generated)
  customer_master_data.csv   customer Master Data (generated)
  product_master_data.csv    product Master Data (generated)
  store_list.csv             the five stores
  data_note.txt              source, rules, cleaning counts, download date
Project-Report/              project report
```

# Retail data warehouse with MESHJOIN: 397,884 sales loaded, none lost

**A streaming ETL that enriches every sale and loads a MySQL star schema without holding the lookup tables in memory.**

| | |
|---|---|
| **Problem** | Sales must reach the warehouse soon after they happen, each needing customer and product details from tables assumed too large for memory, even when arrivals spike. |
| **Solution** | A multi-threaded Python ETL using the MESHJOIN algorithm, parking store batches on disk during overload, plus a star schema and 20 OLAP queries. |
| **Result** | **397,884 of 397,884 rows loaded in a clean run.** The analysis also found two cancelled orders inflating revenue by 2.8%. |
| **My role** | Course project (data warehousing), submitted by me. |

![Monthly revenue](docs/images/monthly_revenue.png)

## Problem

A retailer wants new sales in the warehouse soon after they happen. Each sale names a customer and a product but does not describe them, and the lookup tables are assumed too large to keep in memory. MESHJOIN reads those tables one partition at a time in a cycle while the stream keeps flowing, and a transaction leaves memory once it has met every partition. When arrivals outpace the join, lower-priority store batches are parked on disk and replayed later.

## Data

**Online Retail** (Chen, D., 2015), UCI Machine Learning Repository, [dataset 352](https://archive.ics.uci.edu/dataset/352/online+retail), DOI [10.24432/C5BW33](https://doi.org/10.24432/C5BW33), licensed **CC BY 4.0**. A UK online retailer, 1 Dec 2010 to 9 Dec 2011; prices in pounds sterling.

| Step | Rows |
|---|---|
| Raw file (one row per product in an invoice) | 541,909 |
| Cancellation rows removed | 9,288 |
| Quantity or price not positive, removed | 1,336 and 1,181 |
| No customer id, removed | 132,220 |
| **Loaded** | **397,884** (4,338 customers, 3,665 product codes) |

**Generated attributes.** The source has no store, supplier, product category or customer demographics. [`prepare_data.py`](Mesh-Join/prepare_data.py) creates them deterministically from MD5 hashes of the ids, and also splits invoices into about 70% "online" and 30% "store". They exist so the warehouse has dimensions to join and query. **Results grouped by them describe the rule, not a real business.**

## Method

```mermaid
flowchart LR
  A[Online stream CSV] --> B[Stream buffer<br/>1,000 transactions]
  P[(Hourly store groups<br/>48 batches)] --> B
  B -->|overload| S[(Shed table)]
  S -->|replayed off-peak| M
  B --> M[MESHJOIN<br/>hash tables + queue]
  C[(Customer master<br/>9 partitions)] --> M
  R[(Product master<br/>8 partitions)] --> M
  M --> D[(Star schema)]
```

Three threads: one replays the online stream, one releases a store batch each simulated hour, one runs MESHJOIN and loads the warehouse. Chunk size and partition size are 500. Details: [run guide](docs/run-guide.md).

### Star schema

```mermaid
erDiagram
  dim_customer ||--o{ fact_sales : customer_key
  dim_product  ||--o{ fact_sales : product_key
  dim_supplier ||--o{ fact_sales : supplier_key
  dim_store    ||--o{ fact_sales : store_key
  dim_time     ||--o{ fact_sales : time_key
  fact_sales {
    string transaction_id
    int quantity
    decimal revenue
    int sales_mode "0 online, 1 store"
    string processing_mode "live, periodic or shed"
  }
  dim_time {
    datetime event_time
    int month_no
    int quarter_no
    string day_type
    string season
  }
  dim_product {
    string product_id
    string product_name
    string product_category
  }
  dim_customer {
    int customer_id
    string gender
    string age_group
    string city_category
  }
  dim_store {
    string store_name
    string city
  }
  dim_supplier {
    string supplier_id
    string supplier_name
  }
```

DDL with keys, constraints and a quarterly-sales view: [`Create-DW/create_dw.sql`](Create-DW/create_dw.sql). Queries (ranking, growth and volatility with window functions, `ROLLUP`, seasonal and half-year comparisons): [`Queries-DW/queries.sql`](Queries-DW/queries.sql); their results: [`report_output.txt`](Queries-DW/report_output.txt).

## Results

Full run from a clean clone (MySQL 8.0.46, Windows 11):

| Check | Result |
|---|---|
| Source rows vs rows in `fact_sales` | 397,884 = 397,884, none lost, 0 unmatched |
| Load path | 278,740 live, 12,221 periodic, 106,923 shed to disk and replayed |
| The 20 queries | 0 failed; output identical to the committed `report_output.txt` apart from timings and connection header |
| Load time | about 7 minutes in a stress setting (3,000 transactions/s, 5 s per simulated hour) |

The split between periodic and shed depends on the chosen arrival rate and machine speed. At the default rates (80/s peak) the online stream alone takes about an hour.

![Revenue by weekday and hour](docs/images/weekday_hour.png)

![Top products](docs/images/top_products.png)

## Insights

- **Revenue is seasonal.** September to November 2011 produced 37.8% of the 2011 revenue in the data (which ends on 9 December), and November (GBP 1.16 m) was the largest month.
- **Trading is concentrated in the middle of the day:** 77.2% of all revenue falls between 10:00 and 15:59, and there are no Saturday sales in the data.
- **One cleaning rule inflates revenue.** The two largest lines (GBP 168,470 and 77,184) were each cancelled 12 to 16 minutes later. The rules remove the cancellation row but keep the original sale, so these two alone add about GBP 245,653, 2.8% of the GBP 8.91 m total, and put a product sold once at the top of the product chart. **Recommendation:** match cancellations to their original lines before reporting revenue.

## Limitations and future work

- Store, supplier, category and demographic attributes are generated (see above).
- Revenue is gross: returns and cancellations are not netted off. Postage and manual entries are products in the warehouse (they are excluded only from the product chart).
- The master tables here are small enough to fit in memory; the run shows the algorithm works, not that it is needed at this size.
- No unit tests; correctness is checked end to end by `verify_counts.py`. No comparison of MESHJOIN throughput against another join method.
- Next: net cancellations, add tests for the join, and measure throughput across chunk and partition sizes.

## Run it

Needs Python 3.10+ (tested with 3.15) and MySQL 8.0.

```powershell
git clone https://github.com/abdullahwaheed0112/retail-dw-meshjoin.git
cd retail-dw-meshjoin
pip install -r requirements.txt
cd Mesh-Join
python setup_db.py
python prepare_data.py --download-date 2026-11-03
python main_controller.py --speed peak --peak-rate 3000 --interval 5
```

Each program asks for the database connection; the password is typed and never stored. In the running controller, wait until the online stream has finished (about 2 minutes), then type `non-peak`, then `rate non-peak 3000` so that shed rows are replayed quickly. When it prints `ALL transactions are in the DW`, type `quit`.

```powershell
python verify_counts.py
cd ..\Queries-DW
python run_queries.py
python make_charts.py
```

Expected time: about 3 minutes to prepare the data and 7 to load it. `setup_db.py` drops and recreates the tables, so use it on a database you can overwrite.

## Project structure

```
Create-DW/create_dw.sql    schema, keys, view
Mesh-Join/                 preparation, threads, MESHJOIN, checks
Queries-DW/                20 queries, runner, results, chart script
Data/                      source file (UCI) and generated CSVs
docs/run-guide.md          every option and component in detail
docs/images/               charts
Project-Report/            course report
LICENSE                    MIT, code only
```

## Tech stack

Python (threading, pandas), MySQL 8.0 (star schema, window functions, `ROLLUP`), mysql-connector, Matplotlib.

## My role and contact

Course project for DS3003/DS3004 (data warehousing), submitted by me. The code is under the [MIT licence](LICENSE); the dataset is CC BY 4.0 as credited above. The course report is not covered by the MIT licence. Contact: [github.com/abdullahwaheed0112](https://github.com/abdullahwaheed0112).

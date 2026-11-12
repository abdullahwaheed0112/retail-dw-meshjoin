-- =====================================================================
--  Create-DW : working tables + star schema for the retail-chain DW
--  DS3003 & DS3004 Practical Project (Fall 2026)
--
--  Run order (see ReadMe):  this script  ->  prepare_data.py  ->  main program
--  Re-runnable: every object is dropped first (view, fact, dimensions and
--  working tables), then created again with primary and foreign keys.
--  Works on MySQL 8.x (and MariaDB 10.5+).
-- =====================================================================

CREATE DATABASE IF NOT EXISTS dwh_project;
USE dwh_project;

-- ---------------------------------------------------------------------
-- 1. Drop any old copy (view first, then fact, then dimensions, then
--    working tables)
-- ---------------------------------------------------------------------
DROP VIEW  IF EXISTS STORE_QUARTERLY_SALES;
DROP TABLE IF EXISTS fact_sales;
DROP TABLE IF EXISTS dim_customer;
DROP TABLE IF EXISTS dim_product;
DROP TABLE IF EXISTS dim_supplier;
DROP TABLE IF EXISTS dim_store;
DROP TABLE IF EXISTS dim_time;
DROP TABLE IF EXISTS shed_table;
DROP TABLE IF EXISTS periodic_sales_data;
DROP TABLE IF EXISTS customer_master;
DROP TABLE IF EXISTS product_master;

-- ---------------------------------------------------------------------
-- 2. Working tables (outside the star)
-- ---------------------------------------------------------------------

-- Master Data R, kept on disk. row_no (1..N) lets MESHJOIN read one
-- 500-tuple partition per iteration:  WHERE row_no BETWEEN 500*k+1 AND 500*k+500
CREATE TABLE customer_master (
    row_no                      INT          NOT NULL,
    customer_id                 INT          NOT NULL,
    gender                      VARCHAR(10)  NOT NULL,
    age_group                   VARCHAR(10)  NOT NULL,
    occupation                  VARCHAR(20)  NOT NULL,
    city_category               CHAR(1)      NOT NULL,
    stay_in_current_city_years  VARCHAR(5)   NOT NULL,
    marital_status              VARCHAR(10)  NOT NULL,
    PRIMARY KEY (row_no),
    UNIQUE KEY uq_customer_master_id (customer_id)
);

CREATE TABLE product_master (
    row_no            INT           NOT NULL,
    product_id        VARCHAR(20)   NOT NULL,
    product_name      VARCHAR(255)  NOT NULL,
    product_category  VARCHAR(30)   NOT NULL,
    supplier_id       VARCHAR(10)   NOT NULL,
    supplier_name     VARCHAR(50)   NOT NULL,
    PRIMARY KEY (row_no),
    UNIQUE KEY uq_product_master_id (product_id)
);

-- Staging table for the physical-store (periodic) sales: 48 groups.
-- release_group = 0..47 (sorted by event_time); release_hour = the simulated
-- hour at which that group is released (equal to release_group);
-- released = 1 once the group has been extracted, so it is never extracted twice.
CREATE TABLE periodic_sales_data (
    transaction_id  VARCHAR(20)    NOT NULL,
    customer_id     INT            NOT NULL,
    product_id      VARCHAR(20)    NOT NULL,
    quantity        INT            NOT NULL,
    unit_price      DECIMAL(12,4)  NOT NULL,
    event_time      DATETIME       NOT NULL,
    sales_mode      TINYINT        NOT NULL,      -- 1 = periodic (physical store)
    release_hour    TINYINT        NOT NULL,
    release_group   TINYINT        NOT NULL,
    released        TINYINT        NOT NULL DEFAULT 0,
    KEY idx_periodic_group (released, release_group)
);

-- Periodic transactions shed to disk while MESHJOIN cannot cope (peak).
-- Written and read back by the load-shedding module in meshjoin_thread.py.
--   flag      = the transaction's flag ('Periodic' -- only periodic rows are shed)
--   shed_at   = the time the transaction was shed
--   retrieved = 0 still waiting on the shed disk, 1 read back into MESHJOIN
CREATE TABLE shed_table (
    shed_id         INT            NOT NULL AUTO_INCREMENT,
    transaction_id  VARCHAR(20)    NOT NULL,
    product_id      VARCHAR(20)    NOT NULL,
    customer_id     INT            NOT NULL,
    quantity        INT            NOT NULL,
    unit_price      DECIMAL(12,4)  NOT NULL,
    event_time      DATETIME       NOT NULL,
    sales_mode      TINYINT        NOT NULL,
    flag            VARCHAR(10)    NOT NULL DEFAULT 'Periodic',
    release_group   TINYINT        NOT NULL,
    shed_at         DATETIME       NOT NULL,
    retrieved       TINYINT        NOT NULL DEFAULT 0,
    PRIMARY KEY (shed_id),
    KEY idx_shed_pending (retrieved, shed_id)
);

-- ---------------------------------------------------------------------
-- 3. Star schema: five dimensions + one fact
--    Surrogate keys are *_key; the original business ids are kept too.
-- ---------------------------------------------------------------------
CREATE TABLE dim_customer (
    customer_key                INT          NOT NULL AUTO_INCREMENT,
    customer_id                 INT          NOT NULL,
    gender                      VARCHAR(10)  NOT NULL,
    age_group                   VARCHAR(10)  NOT NULL,
    occupation                  VARCHAR(20)  NOT NULL,
    city_category               CHAR(1)      NOT NULL,
    stay_in_current_city_years  VARCHAR(5)   NOT NULL,
    marital_status              VARCHAR(10)  NOT NULL,
    PRIMARY KEY (customer_key),
    UNIQUE KEY uq_dim_customer_id (customer_id)
);

CREATE TABLE dim_product (
    product_key       INT           NOT NULL AUTO_INCREMENT,
    product_id        VARCHAR(20)   NOT NULL,
    product_name      VARCHAR(255)  NOT NULL,
    product_category  VARCHAR(30)   NOT NULL,
    PRIMARY KEY (product_key),
    UNIQUE KEY uq_dim_product_id (product_id)
);

CREATE TABLE dim_supplier (
    supplier_key   INT          NOT NULL AUTO_INCREMENT,
    supplier_id    VARCHAR(10)  NOT NULL,
    supplier_name  VARCHAR(50)  NOT NULL,
    PRIMARY KEY (supplier_key),
    UNIQUE KEY uq_dim_supplier_id (supplier_id)
);

CREATE TABLE dim_store (
    store_key   INT          NOT NULL AUTO_INCREMENT,
    store_id    INT          NOT NULL,
    store_name  VARCHAR(50)  NOT NULL,
    city        VARCHAR(30)  NOT NULL,
    PRIMARY KEY (store_key),
    UNIQUE KEY uq_dim_store_id (store_id)
);

-- One time tuple per distinct event_time; every part is stored as its own
-- column so queries can group by it without reading the timestamp again.
--   day_type  : 'Weekday' (Mon-Fri) / 'Weekend' (Sat, Sun)
--   season    : Spring Mar-May, Summer Jun-Aug, Fall Sep-Nov, Winter Dec-Feb
--   half_year : 'H1' Jan-Jun, 'H2' Jul-Dec
CREATE TABLE dim_time (
    time_key      INT          NOT NULL AUTO_INCREMENT,
    event_time    DATETIME     NOT NULL,
    full_date     DATE         NOT NULL,
    hour_of_day   TINYINT      NOT NULL,
    day_of_month  TINYINT      NOT NULL,
    month_no      TINYINT      NOT NULL,
    quarter_no    TINYINT      NOT NULL,
    year_no       SMALLINT     NOT NULL,
    day_of_week   VARCHAR(10)  NOT NULL,
    day_type      VARCHAR(7)   NOT NULL,
    season        VARCHAR(6)   NOT NULL,
    half_year     CHAR(2)      NOT NULL,
    PRIMARY KEY (time_key),
    UNIQUE KEY uq_dim_time_event (event_time),
    KEY idx_dim_time_date (full_date)
);

-- One fact tuple = one transaction (one product in one shopping cart).
--   revenue         = quantity * unit_price, computed at consolidation time
--   sales_mode      : 0 online, 1 periodic (physical store) -- as in the source
--   processing_mode : how the tuple reached the DW: 'live' (online stream),
--                     'periodic' (hourly group) or 'shed' (read back from shed_table)
CREATE TABLE fact_sales (
    sales_key        BIGINT         NOT NULL AUTO_INCREMENT,
    transaction_id   VARCHAR(20)    NOT NULL,
    customer_key     INT            NOT NULL,
    product_key      INT            NOT NULL,
    supplier_key     INT            NOT NULL,
    store_key        INT            NOT NULL,
    time_key         INT            NOT NULL,
    quantity         INT            NOT NULL,
    revenue          DECIMAL(14,4)  NOT NULL,
    sales_mode       TINYINT        NOT NULL,
    processing_mode  VARCHAR(10)    NOT NULL,
    PRIMARY KEY (sales_key),
    KEY idx_fact_txn_product (transaction_id, product_key),
    CONSTRAINT fk_fact_customer FOREIGN KEY (customer_key) REFERENCES dim_customer (customer_key),
    CONSTRAINT fk_fact_product  FOREIGN KEY (product_key)  REFERENCES dim_product  (product_key),
    CONSTRAINT fk_fact_supplier FOREIGN KEY (supplier_key) REFERENCES dim_supplier (supplier_key),
    CONSTRAINT fk_fact_store    FOREIGN KEY (store_key)    REFERENCES dim_store    (store_key),
    CONSTRAINT fk_fact_time     FOREIGN KEY (time_key)     REFERENCES dim_time     (time_key),
    CONSTRAINT chk_fact_sales_mode CHECK (sales_mode IN (0, 1)),
    CONSTRAINT chk_fact_proc_mode  CHECK (processing_mode IN ('live', 'periodic', 'shed'))
);

-- ---------------------------------------------------------------------
-- 4. View: total quarterly sales by store (Q20)
--    MySQL ignores ORDER BY inside CREATE VIEW, so the ordering goes on the
--    SELECT that reads the view:
--      SELECT * FROM STORE_QUARTERLY_SALES ORDER BY store_name, year_no, quarter_no;
-- ---------------------------------------------------------------------
CREATE VIEW STORE_QUARTERLY_SALES AS
SELECT  s.store_name,
        t.year_no,
        t.quarter_no,
        SUM(f.revenue) AS total_sales
FROM    fact_sales f
JOIN    dim_store  s ON s.store_key = f.store_key
JOIN    dim_time   t ON t.time_key  = f.time_key
GROUP BY s.store_name, t.year_no, t.quarter_no;

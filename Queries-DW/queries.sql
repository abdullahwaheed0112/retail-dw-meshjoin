-- =====================================================================
--  Queries-DW : OLAP analysis of the retail-chain DW (spec Sec. 10)
--  DS3003 & DS3004 Practical Project (Fall 2026) -- MySQL 8.0
--
--  Every revenue figure uses the revenue stored on fact_sales
--  (revenue = quantity x unit_price, computed at consolidation time).
--  Growth / volatility = percentage change from the previous period:
--      100 * (current - previous) / previous
--
--  Dates actually loaded in the DW: 2010-12-01 08:26 .. 2011-12-09 12:50.
--    "the loaded year"       = 2011 (2011-01-01 .. 2011-12-09); 2010 holds
--                              only December 2010, so it is not a full year.
--    "the latest six months" = 2011-07 .. 2011-12 (July 2011 - 9 Dec 2011).
--
--  Run:  mysql -u <user> -p dwh_project < queries.sql
--   or:  python run_queries.py --out report_output.txt
-- =====================================================================

USE dwh_project;

-- =====================================================================
-- Q1: Top revenue-generating products on weekdays and weekends with monthly drill-down
--     Top 5 products by 2011 revenue inside each day type (Weekday / Weekend),
--     then drilled down to the twelve months of 2011 (loaded year 2011-01-01..2011-12-09).
-- =====================================================================
WITH ranked AS (
    SELECT t.day_type, f.product_key, SUM(f.revenue) AS year_revenue,
           RANK() OVER (PARTITION BY t.day_type ORDER BY SUM(f.revenue) DESC) AS rnk
    FROM   fact_sales f
    JOIN   dim_time t ON t.time_key = f.time_key
    WHERE  t.year_no = 2011
    GROUP BY t.day_type, f.product_key
)
SELECT r.day_type, r.rnk AS product_rank, p.product_id, p.product_name,
       ROUND(r.year_revenue, 2) AS revenue_2011,
       t.month_no,
       ROUND(SUM(f.revenue), 2) AS month_revenue
FROM   ranked r
JOIN   dim_product p ON p.product_key = r.product_key
JOIN   fact_sales f  ON f.product_key = r.product_key
JOIN   dim_time t    ON t.time_key = f.time_key
                    AND t.year_no = 2011 AND t.day_type = r.day_type
WHERE  r.rnk <= 5
GROUP BY r.day_type, r.rnk, p.product_id, p.product_name, r.year_revenue, t.month_no
ORDER BY r.day_type, r.rnk, t.month_no;

-- =====================================================================
-- Q2: Customer demographics by purchase amount with city category
--     Total purchase amount by gender and age group, detailed by city category
--     (ROLLUP adds the gender/age subtotal over all city categories).
-- =====================================================================
SELECT IF(GROUPING(c.gender), 'ALL', c.gender)               AS gender,
       IF(GROUPING(c.age_group), 'ALL', c.age_group)         AS age_group,
       IF(GROUPING(c.city_category), 'ALL', c.city_category) AS city_category,
       COUNT(DISTINCT c.customer_key)                        AS customers,
       ROUND(SUM(f.revenue), 2)                              AS purchase_amount
FROM   fact_sales f
JOIN   dim_customer c ON c.customer_key = f.customer_key
GROUP BY c.gender, c.age_group, c.city_category WITH ROLLUP
ORDER BY GROUPING(c.gender), c.gender, GROUPING(c.age_group), c.age_group,
         GROUPING(c.city_category), c.city_category;

-- =====================================================================
-- Q3: Product category sales by occupation
-- =====================================================================
SELECT p.product_category, c.occupation,
       SUM(f.quantity)          AS units_sold,
       ROUND(SUM(f.revenue), 2) AS total_sales
FROM   fact_sales f
JOIN   dim_product  p ON p.product_key  = f.product_key
JOIN   dim_customer c ON c.customer_key = f.customer_key
GROUP BY p.product_category, c.occupation
ORDER BY p.product_category, total_sales DESC;

-- =====================================================================
-- Q4: Total purchases by gender and age group with quarterly trend
--     Quarters of the loaded year 2011 (Q4 2011 ends on 2011-12-09).
-- =====================================================================
SELECT c.gender, c.age_group,
       ROUND(SUM(CASE WHEN t.quarter_no = 1 THEN f.revenue ELSE 0 END), 2) AS q1_2011,
       ROUND(SUM(CASE WHEN t.quarter_no = 2 THEN f.revenue ELSE 0 END), 2) AS q2_2011,
       ROUND(SUM(CASE WHEN t.quarter_no = 3 THEN f.revenue ELSE 0 END), 2) AS q3_2011,
       ROUND(SUM(CASE WHEN t.quarter_no = 4 THEN f.revenue ELSE 0 END), 2) AS q4_2011,
       ROUND(SUM(f.revenue), 2)                                          AS total_2011
FROM   fact_sales f
JOIN   dim_customer c ON c.customer_key = f.customer_key
JOIN   dim_time     t ON t.time_key     = f.time_key
WHERE  t.year_no = 2011
GROUP BY c.gender, c.age_group
ORDER BY c.gender, c.age_group;

-- =====================================================================
-- Q5: Top occupations by product category sales
--     Top 5 occupations by revenue within each product category.
-- =====================================================================
WITH occ AS (
    SELECT p.product_category, c.occupation, SUM(f.revenue) AS sales,
           RANK() OVER (PARTITION BY p.product_category ORDER BY SUM(f.revenue) DESC) AS rnk
    FROM   fact_sales f
    JOIN   dim_product  p ON p.product_key  = f.product_key
    JOIN   dim_customer c ON c.customer_key = f.customer_key
    GROUP BY p.product_category, c.occupation
)
SELECT product_category, rnk AS occupation_rank, occupation, ROUND(sales, 2) AS total_sales
FROM   occ
WHERE  rnk <= 5
ORDER BY product_category, rnk;

-- =====================================================================
-- Q6: City category performance by marital status with monthly breakdown
--     Latest six months present in the DW: 2011-07 .. 2011-12
--     (December 2011 only up to 2011-12-09). The six months are found from
--     the data, not typed in.
-- =====================================================================
WITH last6 AS (
    SELECT DISTINCT year_no, month_no
    FROM   dim_time
    ORDER BY year_no DESC, month_no DESC
    LIMIT 6
)
SELECT c.city_category, c.marital_status, t.year_no, t.month_no,
       COUNT(DISTINCT f.transaction_id) AS carts,
       ROUND(SUM(f.revenue), 2)         AS purchase_amount
FROM   fact_sales f
JOIN   dim_customer c ON c.customer_key = f.customer_key
JOIN   dim_time     t ON t.time_key     = f.time_key
JOIN   last6        l ON l.year_no = t.year_no AND l.month_no = t.month_no
GROUP BY c.city_category, c.marital_status, t.year_no, t.month_no
ORDER BY c.city_category, c.marital_status, t.year_no, t.month_no;

-- =====================================================================
-- Q7: Average purchase amount by stay duration and gender
--     avg_per_transaction = average fact revenue (one product in one cart);
--     avg_per_cart        = revenue / number of distinct shopping carts.
-- =====================================================================
SELECT c.stay_in_current_city_years, c.gender,
       COUNT(*)                                                    AS transactions,
       ROUND(AVG(f.revenue), 2)                                    AS avg_per_transaction,
       ROUND(SUM(f.revenue) / COUNT(DISTINCT f.transaction_id), 2) AS avg_per_cart
FROM   fact_sales f
JOIN   dim_customer c ON c.customer_key = f.customer_key
GROUP BY c.stay_in_current_city_years, c.gender
ORDER BY c.stay_in_current_city_years, c.gender;

-- =====================================================================
-- Q8: Top revenue-generating cities by product category
--     City categories A, B, C ranked by revenue inside each product category.
-- =====================================================================
SELECT p.product_category, c.city_category,
       ROUND(SUM(f.revenue), 2) AS revenue,
       RANK() OVER (PARTITION BY p.product_category ORDER BY SUM(f.revenue) DESC) AS city_rank
FROM   fact_sales f
JOIN   dim_product  p ON p.product_key  = f.product_key
JOIN   dim_customer c ON c.customer_key = f.customer_key
GROUP BY p.product_category, c.city_category
ORDER BY p.product_category, city_rank;

-- =====================================================================
-- Q9: Monthly sales growth by product category
--     Month-over-month growth % for each category in the loaded year 2011
--     (January 2011 has no previous month inside 2011, so its growth is NULL).
-- =====================================================================
WITH m AS (
    SELECT p.product_category, t.month_no, SUM(f.revenue) AS sales
    FROM   fact_sales f
    JOIN   dim_product p ON p.product_key = f.product_key
    JOIN   dim_time    t ON t.time_key    = f.time_key
    WHERE  t.year_no = 2011
    GROUP BY p.product_category, t.month_no
)
SELECT product_category, month_no, ROUND(sales, 2) AS sales,
       ROUND(LAG(sales) OVER w, 2) AS previous_month_sales,
       ROUND(100 * (sales - LAG(sales) OVER w) / LAG(sales) OVER w, 2) AS growth_pct
FROM   m
WINDOW w AS (PARTITION BY product_category ORDER BY month_no)
ORDER BY product_category, month_no;

-- =====================================================================
-- Q10: Weekend vs. weekday sales by age group (loaded year 2011)
-- =====================================================================
SELECT c.age_group,
       ROUND(SUM(CASE WHEN t.day_type = 'Weekday' THEN f.revenue ELSE 0 END), 2) AS weekday_sales,
       ROUND(SUM(CASE WHEN t.day_type = 'Weekend' THEN f.revenue ELSE 0 END), 2) AS weekend_sales,
       ROUND(SUM(f.revenue), 2)                                                  AS total_sales,
       ROUND(100 * SUM(CASE WHEN t.day_type = 'Weekend' THEN f.revenue ELSE 0 END)
                 / SUM(f.revenue), 2)                                            AS weekend_share_pct
FROM   fact_sales f
JOIN   dim_customer c ON c.customer_key = f.customer_key
JOIN   dim_time     t ON t.time_key     = f.time_key
WHERE  t.year_no = 2011
GROUP BY c.age_group
ORDER BY c.age_group;

-- =====================================================================
-- Q11: Top revenue-generating products on weekdays and weekends, grouped by month
--      For every month of 2011 and every day type, the top 5 products of that
--      month (Q1 ranks over the whole year; Q11 ranks inside each month).
-- =====================================================================
WITH pm AS (
    SELECT t.month_no, t.day_type, f.product_key, SUM(f.revenue) AS revenue,
           ROW_NUMBER() OVER (PARTITION BY t.month_no, t.day_type
                              ORDER BY SUM(f.revenue) DESC, f.product_key) AS rn
    FROM   fact_sales f
    JOIN   dim_time t ON t.time_key = f.time_key
    WHERE  t.year_no = 2011
    GROUP BY t.month_no, t.day_type, f.product_key
)
SELECT pm.month_no, pm.day_type, pm.rn AS product_rank,
       p.product_id, p.product_name, ROUND(pm.revenue, 2) AS revenue
FROM   pm
JOIN   dim_product p ON p.product_key = pm.product_key
WHERE  pm.rn <= 5
ORDER BY pm.month_no, pm.day_type, pm.rn;

-- =====================================================================
-- Q12: Quarterly store revenue growth (loaded year 2011)
--      Growth % from one quarter to the next for each store; Q1 2011 is
--      compared with nothing (NULL).  Q4 2011 runs only to 2011-12-09.
-- =====================================================================
WITH q AS (
    SELECT s.store_name, t.quarter_no, SUM(f.revenue) AS revenue
    FROM   fact_sales f
    JOIN   dim_store s ON s.store_key = f.store_key
    JOIN   dim_time  t ON t.time_key  = f.time_key
    WHERE  t.year_no = 2011
    GROUP BY s.store_name, t.quarter_no
)
SELECT store_name, quarter_no, ROUND(revenue, 2) AS revenue,
       ROUND(LAG(revenue) OVER w, 2) AS previous_quarter,
       ROUND(100 * (revenue - LAG(revenue) OVER w) / LAG(revenue) OVER w, 2) AS growth_pct
FROM   q
WINDOW w AS (PARTITION BY store_name ORDER BY quarter_no)
ORDER BY store_name, quarter_no;

-- =====================================================================
-- Q13: Detailed supplier sales contribution by store and product name
--      Grouped by store, then supplier, then product name; the contribution
--      columns give each line's share of its store and of its supplier-in-store.
-- =====================================================================
SELECT s.store_name, su.supplier_id, su.supplier_name, p.product_name,
       ROUND(SUM(f.revenue), 2) AS revenue,
       ROUND(100 * SUM(f.revenue) /
             SUM(SUM(f.revenue)) OVER (PARTITION BY s.store_name), 4) AS pct_of_store,
       ROUND(100 * SUM(f.revenue) /
             SUM(SUM(f.revenue)) OVER (PARTITION BY s.store_name, su.supplier_id), 4)
                                                                     AS pct_of_supplier_in_store
FROM   fact_sales f
JOIN   dim_store    s  ON s.store_key     = f.store_key
JOIN   dim_supplier su ON su.supplier_key = f.supplier_key
JOIN   dim_product  p  ON p.product_key   = f.product_key
GROUP BY s.store_name, su.supplier_id, su.supplier_name, p.product_name
ORDER BY s.store_name, su.supplier_id, revenue DESC;

-- =====================================================================
-- Q14: Seasonal analysis of product sales
--      Spring Mar-May, Summer Jun-Aug, Fall Sep-Nov, Winter Dec-Feb
--      (all loaded dates, 2010-12-01 .. 2011-12-09).
-- =====================================================================
SELECT p.product_id, p.product_name,
       ROUND(SUM(CASE WHEN t.season = 'Spring' THEN f.revenue ELSE 0 END), 2) AS spring_sales,
       ROUND(SUM(CASE WHEN t.season = 'Summer' THEN f.revenue ELSE 0 END), 2) AS summer_sales,
       ROUND(SUM(CASE WHEN t.season = 'Fall'   THEN f.revenue ELSE 0 END), 2) AS fall_sales,
       ROUND(SUM(CASE WHEN t.season = 'Winter' THEN f.revenue ELSE 0 END), 2) AS winter_sales,
       ROUND(SUM(f.revenue), 2)                                               AS total_sales
FROM   fact_sales f
JOIN   dim_product p ON p.product_key = f.product_key
JOIN   dim_time    t ON t.time_key    = f.time_key
GROUP BY p.product_key, p.product_id, p.product_name
ORDER BY total_sales DESC;

-- =====================================================================
-- Q15: Store-wise and supplier-wise monthly revenue volatility
--      % change in revenue from one month to the next for every
--      (store, supplier) pair, over all loaded months 2010-12 .. 2011-12.
-- =====================================================================
WITH sm AS (
    SELECT s.store_name, su.supplier_name, t.year_no, t.month_no, SUM(f.revenue) AS revenue
    FROM   fact_sales f
    JOIN   dim_store    s  ON s.store_key     = f.store_key
    JOIN   dim_supplier su ON su.supplier_key = f.supplier_key
    JOIN   dim_time     t  ON t.time_key      = f.time_key
    GROUP BY s.store_name, su.supplier_name, t.year_no, t.month_no
)
SELECT store_name, supplier_name, year_no, month_no, ROUND(revenue, 2) AS revenue,
       ROUND(LAG(revenue) OVER w, 2) AS previous_month,
       ROUND(100 * (revenue - LAG(revenue) OVER w) / LAG(revenue) OVER w, 2) AS volatility_pct
FROM   sm
WINDOW w AS (PARTITION BY store_name, supplier_name ORDER BY year_no, month_no)
ORDER BY store_name, supplier_name, year_no, month_no;

-- =====================================================================
-- Q16: Top 5 products purchased together
--      A shopping cart is one transaction_id.  Pairs are unordered
--      (product_key a < b) and counted as DISTINCT carts, so a product that
--      appears twice in one cart does not count that pair twice.
--      The self-join uses the index (transaction_id, product_key) on fact_sales.
-- =====================================================================
SELECT pa.product_id AS product_a_id, pa.product_name AS product_a,
       pb.product_id AS product_b_id, pb.product_name AS product_b,
       x.carts       AS carts_together
FROM (
    SELECT a.product_key AS pa_key, b.product_key AS pb_key,
           COUNT(DISTINCT a.transaction_id) AS carts
    FROM   fact_sales a
    JOIN   fact_sales b ON b.transaction_id = a.transaction_id
                       AND b.product_key   > a.product_key
    GROUP BY a.product_key, b.product_key
    ORDER BY carts DESC
    LIMIT 5
) x
JOIN dim_product pa ON pa.product_key = x.pa_key
JOIN dim_product pb ON pb.product_key = x.pb_key
ORDER BY x.carts DESC;

-- =====================================================================
-- Q17: Yearly revenue by store, supplier, and product with ROLLUP
--      Rows: product, supplier subtotal, store subtotal, year total and the
--      grand total (years loaded: 2010 = December only, 2011).
-- =====================================================================
SELECT IF(GROUPING(t.year_no),       'GRAND TOTAL',    CAST(t.year_no AS CHAR)) AS year_no,
       IF(GROUPING(s.store_name),    'ALL STORES',     s.store_name)            AS store_name,
       IF(GROUPING(su.supplier_name),'ALL SUPPLIERS',  su.supplier_name)        AS supplier_name,
       IF(GROUPING(p.product_name),  'ALL PRODUCTS',   p.product_name)          AS product_name,
       ROUND(SUM(f.revenue), 2) AS revenue
FROM   fact_sales f
JOIN   dim_time     t  ON t.time_key      = f.time_key
JOIN   dim_store    s  ON s.store_key     = f.store_key
JOIN   dim_supplier su ON su.supplier_key = f.supplier_key
JOIN   dim_product  p  ON p.product_key   = f.product_key
GROUP BY t.year_no, s.store_name, su.supplier_name, p.product_name WITH ROLLUP
ORDER BY GROUPING(t.year_no), t.year_no, GROUPING(s.store_name), s.store_name,
         GROUPING(su.supplier_name), su.supplier_name, GROUPING(p.product_name), p.product_name;

-- =====================================================================
-- Q18: Revenue and volume by product for the two halves of the year
--      Loaded year 2011: H1 = Jan-Jun 2011, H2 = Jul 2011 - 2011-12-09.
-- =====================================================================
SELECT p.product_id, p.product_name,
       SUM(CASE WHEN t.half_year = 'H1' THEN f.quantity ELSE 0 END)           AS h1_quantity,
       ROUND(SUM(CASE WHEN t.half_year = 'H1' THEN f.revenue ELSE 0 END), 2)  AS h1_revenue,
       SUM(CASE WHEN t.half_year = 'H2' THEN f.quantity ELSE 0 END)           AS h2_quantity,
       ROUND(SUM(CASE WHEN t.half_year = 'H2' THEN f.revenue ELSE 0 END), 2)  AS h2_revenue,
       SUM(f.quantity)                                                        AS year_quantity,
       ROUND(SUM(f.revenue), 2)                                               AS year_revenue
FROM   fact_sales f
JOIN   dim_product p ON p.product_key = f.product_key
JOIN   dim_time    t ON t.time_key    = f.time_key
WHERE  t.year_no = 2011
GROUP BY p.product_key, p.product_id, p.product_name
ORDER BY year_revenue DESC;

-- =====================================================================
-- Q19: High revenue spikes
--      Daily revenue per product; the product's average daily revenue is taken
--      over the days on which it sold (all loaded dates). A spike is a day with
--      revenue > 2 x that average.
-- =====================================================================
WITH daily AS (
    SELECT f.product_key, t.full_date, SUM(f.revenue) AS day_revenue
    FROM   fact_sales f
    JOIN   dim_time t ON t.time_key = f.time_key
    GROUP BY f.product_key, t.full_date
), avgd AS (
    SELECT product_key, full_date, day_revenue,
           AVG(day_revenue) OVER (PARTITION BY product_key) AS avg_daily_revenue
    FROM   daily
)
SELECT p.product_id, p.product_name, a.full_date,
       ROUND(a.day_revenue, 2)                       AS day_revenue,
       ROUND(a.avg_daily_revenue, 2)                 AS avg_daily_revenue,
       ROUND(a.day_revenue / a.avg_daily_revenue, 2) AS times_average
FROM   avgd a
JOIN   dim_product p ON p.product_key = a.product_key
WHERE  a.day_revenue > 2 * a.avg_daily_revenue
ORDER BY times_average DESC, p.product_id, a.full_date;

-- =====================================================================
-- Q20: View STORE_QUARTERLY_SALES
--      Total quarterly sales by store.  MySQL does not keep ORDER BY inside
--      CREATE VIEW, so the ordering is on the SELECT that reads the view.
-- =====================================================================
DROP VIEW IF EXISTS STORE_QUARTERLY_SALES;
CREATE VIEW STORE_QUARTERLY_SALES AS
SELECT  s.store_name,
        t.year_no,
        t.quarter_no,
        SUM(f.revenue) AS total_sales
FROM    fact_sales f
JOIN    dim_store  s ON s.store_key = f.store_key
JOIN    dim_time   t ON t.time_key  = f.time_key
GROUP BY s.store_name, t.year_no, t.quarter_no;

SELECT store_name, year_no, quarter_no, ROUND(total_sales, 2) AS total_sales
FROM   STORE_QUARTERLY_SALES
ORDER BY store_name, year_no, quarter_no;

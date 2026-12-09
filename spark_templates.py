"""Ready-made PySpark jobs for the Spark tab's code editor.

The TPC-DS templates run standard TPC-DS queries (default qualification parameters)
against the first catalog checked in the app, in the schema set at the top of the job.
"""
from __future__ import annotations

from wxd_storage import SPARK_TEMPLATE

TPCDS_SCHEMA = "tpcds_sf10"

TPCDS_QUERIES: dict[str, str] = {
    "q1": """
WITH customer_total_return AS (
  SELECT sr_customer_sk AS ctr_customer_sk, sr_store_sk AS ctr_store_sk,
         sum(sr_return_amt) AS ctr_total_return
  FROM store_returns, date_dim
  WHERE sr_returned_date_sk = d_date_sk AND d_year = 2000
  GROUP BY sr_customer_sk, sr_store_sk)
SELECT c_customer_id
FROM customer_total_return ctr1, store, customer
WHERE ctr1.ctr_total_return > (SELECT avg(ctr_total_return) * 1.2
                               FROM customer_total_return ctr2
                               WHERE ctr1.ctr_store_sk = ctr2.ctr_store_sk)
  AND s_store_sk = ctr1.ctr_store_sk
  AND s_state = 'TN'
  AND ctr1.ctr_customer_sk = c_customer_sk
ORDER BY c_customer_id
LIMIT 100
""",
    "q2": """
WITH wscs AS (
  SELECT sold_date_sk, sales_price FROM (
    SELECT ws_sold_date_sk AS sold_date_sk, ws_ext_sales_price AS sales_price FROM web_sales
    UNION ALL
    SELECT cs_sold_date_sk AS sold_date_sk, cs_ext_sales_price AS sales_price FROM catalog_sales) x),
wswscs AS (
  SELECT d_week_seq,
    sum(CASE WHEN d_day_name = 'Sunday'    THEN sales_price ELSE NULL END) AS sun_sales,
    sum(CASE WHEN d_day_name = 'Monday'    THEN sales_price ELSE NULL END) AS mon_sales,
    sum(CASE WHEN d_day_name = 'Tuesday'   THEN sales_price ELSE NULL END) AS tue_sales,
    sum(CASE WHEN d_day_name = 'Wednesday' THEN sales_price ELSE NULL END) AS wed_sales,
    sum(CASE WHEN d_day_name = 'Thursday'  THEN sales_price ELSE NULL END) AS thu_sales,
    sum(CASE WHEN d_day_name = 'Friday'    THEN sales_price ELSE NULL END) AS fri_sales,
    sum(CASE WHEN d_day_name = 'Saturday'  THEN sales_price ELSE NULL END) AS sat_sales
  FROM wscs, date_dim
  WHERE d_date_sk = sold_date_sk
  GROUP BY d_week_seq)
SELECT d_week_seq1,
  round(sun_sales1 / sun_sales2, 2), round(mon_sales1 / mon_sales2, 2),
  round(tue_sales1 / tue_sales2, 2), round(wed_sales1 / wed_sales2, 2),
  round(thu_sales1 / thu_sales2, 2), round(fri_sales1 / fri_sales2, 2),
  round(sat_sales1 / sat_sales2, 2)
FROM
  (SELECT wswscs.d_week_seq AS d_week_seq1, sun_sales AS sun_sales1, mon_sales AS mon_sales1,
          tue_sales AS tue_sales1, wed_sales AS wed_sales1, thu_sales AS thu_sales1,
          fri_sales AS fri_sales1, sat_sales AS sat_sales1
   FROM wswscs, date_dim
   WHERE date_dim.d_week_seq = wswscs.d_week_seq AND d_year = 2001) y,
  (SELECT wswscs.d_week_seq AS d_week_seq2, sun_sales AS sun_sales2, mon_sales AS mon_sales2,
          tue_sales AS tue_sales2, wed_sales AS wed_sales2, thu_sales AS thu_sales2,
          fri_sales AS fri_sales2, sat_sales AS sat_sales2
   FROM wswscs, date_dim
   WHERE date_dim.d_week_seq = wswscs.d_week_seq AND d_year = 2001 + 1) z
WHERE d_week_seq1 = d_week_seq2 - 53
ORDER BY d_week_seq1
""",
    "q3": """
SELECT dt.d_year, item.i_brand_id AS brand_id, item.i_brand AS brand,
       sum(ss_ext_sales_price) AS sum_agg
FROM date_dim dt, store_sales, item
WHERE dt.d_date_sk = store_sales.ss_sold_date_sk
  AND store_sales.ss_item_sk = item.i_item_sk
  AND item.i_manufact_id = 128
  AND dt.d_moy = 11
GROUP BY dt.d_year, item.i_brand, item.i_brand_id
ORDER BY dt.d_year, sum_agg DESC, brand_id
LIMIT 100
""",
    "q5": """
WITH ssr AS (
  SELECT s_store_id, sum(sales_price) AS sales, sum(profit) AS profit,
         sum(return_amt) AS returns, sum(net_loss) AS profit_loss
  FROM (
    SELECT ss_store_sk AS store_sk, ss_sold_date_sk AS date_sk, ss_ext_sales_price AS sales_price,
           ss_net_profit AS profit, cast(0 AS decimal(7,2)) AS return_amt, cast(0 AS decimal(7,2)) AS net_loss
    FROM store_sales
    UNION ALL
    SELECT sr_store_sk AS store_sk, sr_returned_date_sk AS date_sk, cast(0 AS decimal(7,2)) AS sales_price,
           cast(0 AS decimal(7,2)) AS profit, sr_return_amt AS return_amt, sr_net_loss AS net_loss
    FROM store_returns) salesreturns, date_dim, store
  WHERE date_sk = d_date_sk
    AND d_date BETWEEN cast('2000-08-23' AS date) AND date_add(cast('2000-08-23' AS date), 14)
    AND store_sk = s_store_sk
  GROUP BY s_store_id),
csr AS (
  SELECT cp_catalog_page_id, sum(sales_price) AS sales, sum(profit) AS profit,
         sum(return_amt) AS returns, sum(net_loss) AS profit_loss
  FROM (
    SELECT cs_catalog_page_sk AS page_sk, cs_sold_date_sk AS date_sk, cs_ext_sales_price AS sales_price,
           cs_net_profit AS profit, cast(0 AS decimal(7,2)) AS return_amt, cast(0 AS decimal(7,2)) AS net_loss
    FROM catalog_sales
    UNION ALL
    SELECT cr_catalog_page_sk AS page_sk, cr_returned_date_sk AS date_sk, cast(0 AS decimal(7,2)) AS sales_price,
           cast(0 AS decimal(7,2)) AS profit, cr_return_amount AS return_amt, cr_net_loss AS net_loss
    FROM catalog_returns) salesreturns, date_dim, catalog_page
  WHERE date_sk = d_date_sk
    AND d_date BETWEEN cast('2000-08-23' AS date) AND date_add(cast('2000-08-23' AS date), 14)
    AND page_sk = cp_catalog_page_sk
  GROUP BY cp_catalog_page_id),
wsr AS (
  SELECT web_site_id, sum(sales_price) AS sales, sum(profit) AS profit,
         sum(return_amt) AS returns, sum(net_loss) AS profit_loss
  FROM (
    SELECT ws_web_site_sk AS wsr_web_site_sk, ws_sold_date_sk AS date_sk, ws_ext_sales_price AS sales_price,
           ws_net_profit AS profit, cast(0 AS decimal(7,2)) AS return_amt, cast(0 AS decimal(7,2)) AS net_loss
    FROM web_sales
    UNION ALL
    SELECT ws_web_site_sk AS wsr_web_site_sk, wr_returned_date_sk AS date_sk, cast(0 AS decimal(7,2)) AS sales_price,
           cast(0 AS decimal(7,2)) AS profit, wr_return_amt AS return_amt, wr_net_loss AS net_loss
    FROM web_returns LEFT OUTER JOIN web_sales
      ON (wr_item_sk = ws_item_sk AND wr_order_number = ws_order_number)) salesreturns, date_dim, web_site
  WHERE date_sk = d_date_sk
    AND d_date BETWEEN cast('2000-08-23' AS date) AND date_add(cast('2000-08-23' AS date), 14)
    AND wsr_web_site_sk = web_site_sk
  GROUP BY web_site_id)
SELECT channel, id, sum(sales) AS sales, sum(returns) AS returns, sum(profit) AS profit
FROM (
  SELECT 'store channel' AS channel, concat('store', s_store_id) AS id, sales, returns,
         (profit - profit_loss) AS profit FROM ssr
  UNION ALL
  SELECT 'catalog channel' AS channel, concat('catalog_page', cp_catalog_page_id) AS id, sales, returns,
         (profit - profit_loss) AS profit FROM csr
  UNION ALL
  SELECT 'web channel' AS channel, concat('web_site', web_site_id) AS id, sales, returns,
         (profit - profit_loss) AS profit FROM wsr) x
GROUP BY ROLLUP (channel, id)
ORDER BY channel, id
LIMIT 100
""",
    "q13": """
SELECT avg(ss_quantity), avg(ss_ext_sales_price), avg(ss_ext_wholesale_cost), sum(ss_ext_wholesale_cost)
FROM store_sales, store, customer_demographics, household_demographics, customer_address, date_dim
WHERE s_store_sk = ss_store_sk
  AND ss_sold_date_sk = d_date_sk AND d_year = 2001
  AND ((ss_hdemo_sk = hd_demo_sk AND cd_demo_sk = ss_cdemo_sk AND cd_marital_status = 'M'
        AND cd_education_status = 'Advanced Degree' AND ss_sales_price BETWEEN 100.00 AND 150.00
        AND hd_dep_count = 3)
    OR (ss_hdemo_sk = hd_demo_sk AND cd_demo_sk = ss_cdemo_sk AND cd_marital_status = 'S'
        AND cd_education_status = 'College' AND ss_sales_price BETWEEN 50.00 AND 100.00
        AND hd_dep_count = 1)
    OR (ss_hdemo_sk = hd_demo_sk AND cd_demo_sk = ss_cdemo_sk AND cd_marital_status = 'W'
        AND cd_education_status = '2 yr Degree' AND ss_sales_price BETWEEN 150.00 AND 200.00
        AND hd_dep_count = 1))
  AND ((ss_addr_sk = ca_address_sk AND ca_country = 'United States' AND ca_state IN ('TX', 'OH', 'TX')
        AND ss_net_profit BETWEEN 100 AND 200)
    OR (ss_addr_sk = ca_address_sk AND ca_country = 'United States' AND ca_state IN ('OR', 'NM', 'KY')
        AND ss_net_profit BETWEEN 150 AND 300)
    OR (ss_addr_sk = ca_address_sk AND ca_country = 'United States' AND ca_state IN ('VA', 'TX', 'MS')
        AND ss_net_profit BETWEEN 50 AND 250))
""",
    "q21": """
SELECT * FROM (
  SELECT w_warehouse_name, i_item_id,
    sum(CASE WHEN cast(d_date AS date) < cast('2000-03-11' AS date)
             THEN inv_quantity_on_hand ELSE 0 END) AS inv_before,
    sum(CASE WHEN cast(d_date AS date) >= cast('2000-03-11' AS date)
             THEN inv_quantity_on_hand ELSE 0 END) AS inv_after
  FROM inventory, warehouse, item, date_dim
  WHERE i_current_price BETWEEN 0.99 AND 1.49
    AND i_item_sk = inv_item_sk
    AND inv_warehouse_sk = w_warehouse_sk
    AND inv_date_sk = d_date_sk
    AND d_date BETWEEN date_sub(cast('2000-03-11' AS date), 30) AND date_add(cast('2000-03-11' AS date), 30)
  GROUP BY w_warehouse_name, i_item_id) x
WHERE (CASE WHEN inv_before > 0 THEN inv_after / inv_before ELSE NULL END) BETWEEN 2.0 / 3.0 AND 3.0 / 2.0
ORDER BY w_warehouse_name, i_item_id
LIMIT 100
""",
}

TPCDS_TITLES = {
    "q1": "customers returning >20% more than their store's average (TN, 2000)",
    "q2": "web + catalog sales by weekday, 2001 vs 2002",
    "q3": "brand sales for manufacturer 128 in November",
    "q5": "sales, returns and profit by channel (ROLLUP), 2 weeks of Aug 2000",
    "q13": "store sales averages for demographic / address segments (2001)",
    "q21": "warehouse inventory change around 2000-03-11",
}

# Q4, Q6–Q12, Q14a/b, Q15–Q20 (from Apache Spark's TPC-DS suite) – together Q1–Q21, in query order
from tpcds_extra import EXTRA_QUERIES, EXTRA_TITLES  # noqa: E402


def _qkey(q: str) -> tuple[int, str]:
    return int(q[1:].rstrip("ab")), q[-1] if q[-1] in "ab" else ""


TPCDS_QUERIES = dict(sorted({**TPCDS_QUERIES, **EXTRA_QUERIES}.items(), key=lambda kv: _qkey(kv[0])))
TPCDS_TITLES = {q: {**TPCDS_TITLES, **EXTRA_TITLES}[q] for q in TPCDS_QUERIES}

_HEADER = '''"""{title}

Runs against the first catalog checked in the app (passed as spark.wxd.catalog),
in the schema below. Change SCHEMA if your TPC-DS tables live elsewhere.
"""
import time

from pyspark.sql import SparkSession

SCHEMA = "{schema}"

spark = SparkSession.builder.getOrCreate()
catalog = next(c for c in spark.conf.get("spark.wxd.catalog", "").split(",") if c)

# Expose each TPC-DS table under its plain name, so the queries stay standard
# (views are lazy: nothing is read until a query uses the table).
tables = [r.tableName for r in spark.sql(f"SHOW TABLES IN {{catalog}}.{{SCHEMA}}").collect()]
if not tables:  # otherwise plain names fall through to Spark's default database and fail obscurely
    raise SystemExit(f"No tables in {{catalog}}.{{SCHEMA}} – load the TPC-DS data into this catalog "
                     f"or change SCHEMA at the top of this code.")
for t in tables:
    spark.table(f"{{catalog}}.{{SCHEMA}}.{{t}}").createOrReplaceTempView(t)
print(f"Using {{catalog}}.{{SCHEMA}} ({{len(tables)}} tables)")
'''


def _single(qid: str) -> str:
    sql = TPCDS_QUERIES[qid].strip()
    return _HEADER.format(title=f"TPC-DS {qid.upper()}: {TPCDS_TITLES[qid]}", schema=TPCDS_SCHEMA) + f'''
SQL = """
{sql}
"""

t0 = time.time()
df = spark.sql(SQL)
df.show(100, truncate=False)
print(f"TPC-DS {qid.upper()} finished in {{time.time() - t0:.1f}}s")

spark.stop()
'''


def _all() -> str:
    body = ",\n".join(f'    "{q}": """{TPCDS_QUERIES[q].rstrip()}\n"""' for q in TPCDS_QUERIES)
    return _HEADER.format(title=f"TPC-DS {', '.join(q.upper() for q in TPCDS_QUERIES)} in one job, with a timing summary",
                          schema=TPCDS_SCHEMA) + f'''
QUERIES = {{
{body},
}}

timings = []
for name, sql in QUERIES.items():
    print(f"===== TPC-DS {{name.upper()}} =====")
    t0 = time.time()
    try:
        rows = spark.sql(sql).collect()
        secs = time.time() - t0
        for r in rows[:10]:
            print(r)
        timings.append((name.upper(), "ok", len(rows), round(secs, 1)))
    except Exception as e:  # keep going so one failure doesn't hide the rest
        timings.append((name.upper(), f"failed: {{str(e)[:120]}}", 0, round(time.time() - t0, 1)))

print("===== Summary =====")
spark.createDataFrame(timings, ["query", "status", "rows", "seconds"]).show(truncate=False)

spark.stop()
'''


TEMPLATES: dict[str, str] = {"Catalog explorer (list namespaces)": SPARK_TEMPLATE}
TEMPLATES[f"TPC-DS: all {len(TPCDS_QUERIES)} queries (Q1–Q21) in one job"] = _all()
for _q in TPCDS_QUERIES:
    TEMPLATES[f"TPC-DS {_q.upper()}: {TPCDS_TITLES[_q]}"] = _single(_q)

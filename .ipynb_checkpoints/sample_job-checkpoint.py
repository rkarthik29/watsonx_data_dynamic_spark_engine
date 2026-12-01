"""Sample PySpark job for the Dynamic Spark demo.

Upload to a bucket the engine can read (e.g. s3a://<bucket>/jobs/sample_job.py)
and point the Streamlit app's "Application file" at it.

The app injects the selected watsonx.data catalog(s) into the Spark conf as
`spark.wxd.catalog` (comma separated) and also passes them as arguments, so
this job knows which catalog it was launched against without hard-coding it.
"""
import sys

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("wxd-dynamic-spark-sample").getOrCreate()

catalogs = [c for c in spark.conf.get("spark.wxd.catalog", "").split(",") if c] or sys.argv[1:]
print(f"[wxd] catalogs passed to this job: {catalogs}")

for cat in catalogs:
    print(f"\n[wxd] ===== catalog: {cat} =====")
    namespaces = spark.sql(f"SHOW NAMESPACES IN {cat}").collect()
    for ns in namespaces:
        schema = ns[0]
        print(f"[wxd] schema {cat}.{schema}")
        for t in spark.sql(f"SHOW TABLES IN {cat}.{schema}").collect():
            print(f"[wxd]    table {cat}.{schema}.{t.tableName}")

spark.stop()

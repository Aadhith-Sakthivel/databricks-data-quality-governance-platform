# Databricks notebook source
# MAGIC %md
# MAGIC # 05 Unity Catalog governance
# MAGIC Applies masks, a row filter, tags and grants, then shows what each role can see.

# COMMAND ----------
import logging
import os
import sys

root = os.path.dirname(os.getcwd())  # the notebook runs from <repo>/notebooks
sys.path.insert(0, os.path.join(root, "src"))
logging.basicConfig(level=logging.INFO, format="%(message)s")
logging.getLogger("py4j").setLevel(logging.ERROR)

from dqgov.config import load_config

cfg = load_config()
days = cfg.generator.business_dates

# COMMAND ----------
from dqgov.governance import apply

print(apply.apply_all(spark, cfg))

# COMMAND ----------
display(spark.sql(f"""
    SELECT group_name, privilege, target, status FROM {cfg.table("governance", "grant_log")}
    WHERE applied_at = (SELECT max(applied_at) FROM {cfg.table("governance", "grant_log")}) ORDER BY group_name, target
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ### The same query for three roles
# MAGIC The notebook changes its own role between queries. Unity Catalog applies the policies each time.

# COMMAND ----------
customer = cfg.table("gold", "customer")
sample = f"""
    SELECT customer_id, full_name, email, phone, national_id, country FROM {customer}
    WHERE country = 'SG' AND customer_id > 'C00001000' ORDER BY customer_id LIMIT 5
"""

apply.set_my_roles(spark, cfg)
print("No role. Rows visible:", spark.table(customer).count())

# COMMAND ----------
apply.set_my_roles(spark, cfg, ("country_reader", "SG"))
print("Analyst for Singapore. Rows visible:", spark.table(customer).count())
assert {r.country for r in spark.sql(f"SELECT DISTINCT country FROM {customer}").collect()} == {"SG"}
display(spark.sql(sample))

# COMMAND ----------
apply.set_my_roles(spark, cfg, ("global_reader", None), ("pii_reader", None))
print("Steward with both roles. Rows visible:", spark.table(customer).count())
display(spark.sql(sample))

# COMMAND ----------
# MAGIC %md
# MAGIC ### The dynamic view
# MAGIC Account numbers are masked and only the reader's country is returned.

# COMMAND ----------
apply.set_my_roles(spark, cfg, ("country_reader", "AE"))
display(spark.sql(f"SELECT * FROM {cfg.table('gold', 'transaction_secure')} "
                  "WHERE transaction_id > 'T0000001000' ORDER BY transaction_id LIMIT 5"))

# COMMAND ----------
# MAGIC %md
# MAGIC ### What Unity Catalog records

# COMMAND ----------
display(spark.sql(f"""
    SELECT table_schema, table_name, column_name, mask_name
    FROM {cfg.catalog}.information_schema.column_masks WHERE table_schema LIKE '{cfg.schema_prefix}%' ORDER BY ALL
"""))

# COMMAND ----------
display(spark.sql(f"""
    SELECT tag_value AS pii_class, schema_name, table_name, column_name
    FROM {cfg.catalog}.information_schema.column_tags
    WHERE schema_name LIKE '{cfg.schema_prefix}%' AND tag_name = 'dqgov_pii' ORDER BY ALL
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ### Lineage

# COMMAND ----------
try:
    lineage = spark.sql(f"""
        SELECT DISTINCT source_table_full_name, target_table_full_name
        FROM system.access.table_lineage
        WHERE target_table_full_name LIKE '{cfg.catalog}.{cfg.schema_prefix}_%'
          AND source_table_full_name IS NOT NULL ORDER BY ALL
    """)
    if lineage.isEmpty():
        print("No lineage rows here. They can arrive late. The Lineage tab in Catalog shows the same information.")
    else:
        display(lineage)
except Exception as error:
    print("Lineage system table not available here. Use the Lineage tab in Catalog instead.", str(error)[:200])

# COMMAND ----------
# MAGIC %md
# MAGIC Leave the workspace with no roles assigned.

# COMMAND ----------
apply.set_my_roles(spark, cfg)

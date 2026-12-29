# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Quarantine
# MAGIC Rejected records with their reasons. Records that were only waiting for an account are released when it arrives.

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
display(spark.sql(" UNION ALL ".join(f"""
    SELECT '{name}' AS dataset, status, array_join(failed_rules, ', ') AS failed_rules, count(*) AS records
    FROM {cfg.table("quarantine", name)} GROUP BY ALL
""" for name in cfg.load_order) + " ORDER BY dataset, status, failed_rules"))

# COMMAND ----------
# MAGIC %md
# MAGIC ### Released records

# COMMAND ----------
display(spark.sql(f"""
    SELECT record_id, batch_id, failed_rules, status, released_batch_id, attempts
    FROM {cfg.table("quarantine", "transactions")} WHERE status = 'RELEASED' ORDER BY record_id
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ### Every fault found, compared with every fault planted

# COMMAND ----------
import json
from collections import Counter

from pyspark.sql import functions as F

with open(f"{cfg.landing_path}/manifest.json") as handle:
    manifest = json.load(handle)
planted = Counter()
for day in manifest.values():
    planted.update(day["planted"])
planted["TXN_ACCOUNT_KNOWN"] += planted.pop("TXN_EARLY")
# Highest count per batch: a later rerun finds fewer unknown accounts, because the account has arrived.
found = {r.rule_id: r.failed for r in spark.table(cfg.table("ops", "rule_results")).where("status <> 'STOP'")
         .groupBy("batch_id", "rule_id").agg(F.max("failed").alias("failed"))
         .groupBy("rule_id").agg(F.sum("failed").alias("failed")).where("failed > 0").collect()}
comparison = [(rule, planted[rule], found.get(rule, 0), planted[rule] == found.get(rule, 0))
              for rule in sorted(set(planted) | set(found))]
assert all(row[3] for row in comparison), comparison
display(spark.createDataFrame(comparison, "rule STRING, planted INT, found INT, match BOOLEAN"))

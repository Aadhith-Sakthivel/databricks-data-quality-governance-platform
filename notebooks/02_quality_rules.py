# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Run the quality rules
# MAGIC Checks and publishes each delivery. The last one is damaged, so its transactions are blocked until the source sends them again.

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
rules = [(c.dataset, r.id, r.dimension, r.type, r.severity, cfg.action(r)) for c in cfg.contracts.values() for r in c.rules]
display(spark.createDataFrame(rules, "dataset STRING, rule STRING, dimension STRING, type STRING, severity STRING, action STRING"))

# COMMAND ----------
from dqgov import runner

run_id, outcomes = runner.run_pipeline(spark, cfg)

# COMMAND ----------
run_log = f"""
    SELECT batch_id, dataset, status, received, accepted, quarantined, released
    FROM {cfg.table("ops", "run_log")} WHERE run_id = '{{}}' ORDER BY started_at
"""
display(spark.sql(run_log.format(run_id)))

# COMMAND ----------
# MAGIC %md
# MAGIC ### Why the last delivery was blocked

# COMMAND ----------
display(spark.sql(f"""
    SELECT batch_id, rule_id, status, detail FROM {cfg.table("ops", "rule_results")}
    WHERE run_id = '{run_id}' AND status = 'STOP' ORDER BY rule_id
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ### The source sends the damaged file again

# COMMAND ----------
from dqgov.generator import accept_redelivery

accept_redelivery(cfg.landing_path, days[-1])
second_run, _ = runner.run_pipeline(spark, cfg, [days[-1]])
display(spark.sql(run_log.format(second_run)))

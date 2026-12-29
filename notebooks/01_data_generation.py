# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Setup and data
# MAGIC Creates the schemas and tables, then writes four daily deliveries with planted faults. Safe to run again.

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
from dqgov import tables
from dqgov.generator import SourceGenerator

landing_schema = f"{cfg.catalog}.{cfg.schema_prefix}_landing"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {landing_schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {landing_schema}.files")
tables.create_all(spark, cfg)
manifest = SourceGenerator(cfg.generator, cfg.landing_path).run()

# COMMAND ----------
# MAGIC %md
# MAGIC Records written per delivery. The last transaction file is then cut off on purpose.

# COMMAND ----------
display(spark.createDataFrame([(d, *m["records"].values()) for d, m in manifest.items()],
                              "business_date STRING, customers INT, accounts INT, transactions INT"))

# COMMAND ----------
display(spark.sql(f"SHOW SCHEMAS IN {cfg.catalog} LIKE '{cfg.schema_prefix}*'"))

# COMMAND ----------
# MAGIC %md
# MAGIC To start again from empty tables, uncomment and run the next cell. It drops this project's schemas only.

# COMMAND ----------
# tables.drop_all(spark, cfg); tables.create_all(spark, cfg)

"""Published tables, rebuilt from accepted records only."""

from __future__ import annotations

from pyspark.sql import SparkSession

from dqgov.config import PlatformConfig

CUSTOMER_COLUMNS = "customer_id, full_name, email, phone, national_id, country, segment, updated_at"


def build(spark: SparkSession, cfg: PlatformConfig) -> None:
    """TRUNCATE and INSERT rather than MERGE: a row filter hides rows from whoever runs a MERGE, and hidden
    rows would then be inserted a second time."""
    curated = {name: cfg.table("curated", name) for name in cfg.contracts}
    customer = cfg.table("gold", "customer")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {customer} (
          customer_id STRING, full_name STRING, email STRING, phone STRING, national_id STRING,
          country STRING, segment STRING, updated_at TIMESTAMP
        ) USING DELTA COMMENT 'Customers for analysts. Personal data is masked and rows are filtered by country'
    """)
    spark.sql(f"TRUNCATE TABLE {customer}")
    spark.sql(f"INSERT INTO {customer} ({CUSTOMER_COLUMNS}) SELECT {CUSTOMER_COLUMNS} FROM {curated['customers']}")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {cfg.table("gold", "daily_activity")} USING DELTA
        COMMENT 'Transactions by day, country and currency. No personal data' AS
        SELECT to_date(t.posted_at) AS posted_on, c.country, t.currency, t.channel,
               count(*) AS transactions, sum(t.amount) AS amount
        FROM {curated["transactions"]} t
        JOIN {curated["accounts"]} a USING (account_id)
        JOIN {curated["customers"]} c USING (customer_id)
        GROUP BY ALL
    """)

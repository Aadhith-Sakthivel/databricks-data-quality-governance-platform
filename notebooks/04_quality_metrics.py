# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Quality scorecard
# MAGIC Scores are calculated from the stored rule results.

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
import matplotlib.pyplot as plt
from matplotlib.colors import LinearSegmentedColormap

from dqgov.rules.model import DIMENSIONS

scores = {(r.batch_id, r.dataset, r.dimension): r.score
          for r in spark.table(cfg.table("gold", "quality_scorecard")).collect()}
columns = [*DIMENSIONS, "overall"]
rows = [(d, name) for name in cfg.load_order for d in days]
values = [[scores.get((d, name, c), float("nan")) for c in columns] for d, name in rows]

fig, ax = plt.subplots(figsize=(13, 6.2))
shades = LinearSegmentedColormap.from_list("score", ["#b3541e", "#f3e3c3", "#2f7f79"])
ax.imshow(values, cmap=shades, vmin=98, vmax=100, aspect="auto")
for y, line in enumerate(values):
    for x, value in enumerate(line):
        if value != value:  # no rule of this kind for the dataset
            ax.text(x, y, "no rule", ha="center", va="center", fontsize=8, color="#888888")
        else:
            ax.text(x, y, f"{value:.2f}", ha="center", va="center", fontsize=9,
                    color="white" if value < 98.4 or value > 99.6 else "#222222")
ax.set_xticks(range(len(columns)), [c.replace("_", " ") for c in columns])
ax.set_yticks(range(len(rows)), [f"{name}  {d}" for d, name in rows])
ax.tick_params(length=0)
for edge in ax.spines.values():
    edge.set_visible(False)
for y in range(len(days), len(rows), len(days)):
    ax.axhline(y - 0.5, color="white", linewidth=4)
ax.set_title(f"Data quality score by dimension (0 to 100, target {cfg.score_target:g})", loc="left", fontsize=13, pad=12)
fig.tight_layout()
plt.show()

# COMMAND ----------
display(spark.sql(f"""
    SELECT batch_id, dataset, round(score, 3) AS overall_score, target, status
    FROM {cfg.table("gold", "quality_scorecard")} WHERE dimension = 'overall' ORDER BY dataset, batch_id
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ### Rules that did not pass

# COMMAND ----------
display(spark.sql(f"""
    SELECT batch_id, rule_id, dimension, severity, action, evaluated, failed,
           round(100 * (1 - pass_rate), 3) AS failed_pct, status, detail
    FROM {cfg.table("gold", "rule_scorecard")} WHERE failed > 0 ORDER BY batch_id, rule_id
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ### Run everything again
# MAGIC Published and held records must not change.

# COMMAND ----------
from dqgov import runner

totals = " UNION ALL ".join(
    f"SELECT '{s}.{n}' AS table_name, count(*) AS records, count_if({'true' if s == 'curated' else 'status = \"OPEN\"'}) AS current, "
    f"sum(cast(xxhash64({'record_id, row_hash' if s == 'curated' else 'record_id, status, payload'}) AS DECIMAL(38,0))) AS fingerprint "
    f"FROM {cfg.table(s, n)}" for s in ("curated", "quarantine") for n in cfg.load_order)
before = sorted(spark.sql(totals).collect())
runner.run_pipeline(spark, cfg)
after = sorted(spark.sql(totals).collect())
assert before == after, (before, after)
display(spark.createDataFrame([(a.table_name, b.records, a.records, b.fingerprint == a.fingerprint) for b, a in zip(before, after)],
                              "table_name STRING, records_before BIGINT, records_after BIGINT, same_content BOOLEAN"))

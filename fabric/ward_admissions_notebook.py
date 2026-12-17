# Reference logic as PySpark cells for a Microsoft Fabric Lakehouse notebook.
# Illustration only: the local lab does not run this file. Behaviour, paths and
# table names depend on your workspace and runtime (verify). Use a non-production
# workspace and the synthetic CSVs from ../data only.

# --- Cell 1: parameters --------------------------------------------------------
landing = "Files/landing/admissions"  # upload data/*.csv here (verify path)
bronze_table, silver_table, gold_table = "bronze_admissions", "silver_admissions", "gold_daily_admissions"

# --- Cell 2: bronze - append batches as landed ---------------------------------
from pyspark.sql import functions as F, Window

bronze = (
    spark.read.option("header", True).csv(f"{landing}/*.csv")
    .withColumn("batch", F.input_file_name())
)
bronze.write.mode("overwrite").format("delta").saveAsTable(bronze_table)

# --- Cell 3: silver - incremental on loaded_at, dedupe on admission_id -------------
# A real incremental load would store the watermark between runs; this rebuilds
# from bronze so the example stays self-contained.
b = spark.table(bronze_table)
first_load = b.agg(F.min("loaded_at")).first()[0]
batch1 = b.where(F.col("loaded_at") == first_load)
watermark = batch1.agg(F.max("loaded_at")).first()[0]  # loaded_at, not admitted_at
incremental = b.where(F.col("loaded_at") > watermark)

latest = Window.partitionBy("admission_id").orderBy(F.col("loaded_at").desc())
silver = (
    batch1.unionByName(incremental)
    .withColumn("rn", F.row_number().over(latest))
    .where("rn = 1")
    .drop("rn", "batch")
)
silver.write.mode("overwrite").format("delta").saveAsTable(silver_table)

# --- Cell 4: gold - admissions per day and ward ----------------------------------
gold = (
    spark.table(silver_table)
    .groupBy(F.substring("admitted_at", 1, 10).alias("admit_date"), "ward")
    .agg(F.count("*").alias("admissions"))
)
gold.write.mode("overwrite").format("delta").saveAsTable(gold_table)

# --- Cell 5: reconcile against bronze, not against the layer you just built -------
bronze_distinct = spark.table(bronze_table).select("admission_id").distinct().count()
silver_rows = spark.table(silver_table).count()
gold_total = spark.table(gold_table).agg(F.sum("admissions")).first()[0]
print({"bronze_distinct": bronze_distinct, "silver_rows": silver_rows, "gold_total": gold_total})
assert bronze_distinct == silver_rows == gold_total, "Reconciliation failed"

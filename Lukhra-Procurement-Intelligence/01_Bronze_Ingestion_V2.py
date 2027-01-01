# Databricks notebook source
dbutils.widgets.text("run_id", "")

# COMMAND ----------
# Lukhra Procurement Intelligence V2 | isolated candidate run; never writes to V1.
import re, json
from datetime import datetime, timezone
from decimal import Decimal
from functools import reduce
from pyspark.sql import functions as F, types as T
from pyspark.sql.window import Window

CATALOG = "lukhra_procurement"
ROOT = "/Volumes/lukhra_procurement/bronze/raw_files"
TABLES = """BidfoodTransactions ContractProducts Contracts CustomerOccupancySite
CustomerOccupancyWeekly Customers CustomerSupplierMap DataMatchSuppliers DimDate
Groups LegalEntities PricingHistory ProductCategories ProductMatchRules Products
SalesTransactionBidfood SalesTransactions SiteAddresses Sites SupplierGroups
SupplierProductMap Suppliers Users""".split()
GOLD_KEYS = {
    "executive_kpis": None, "monthly_spend": "MonthStart",
    "supplier_intelligence": "SupplierID", "category_performance": "MajorCategory",
    "customer_performance": "CustomerID", "site_performance": "SiteID",
    "regional_performance": "SiteRegion", "contract_performance": "ContractID",
    "procurement_opportunities": "SalesTransactionID"
}
expected_gold_tables = set(GOLD_KEYS)
RUN_ID = dbutils.widgets.get("run_id").strip()
if not re.fullmatch(r"[a-z0-9_]{1,48}", RUN_ID):
    raise ValueError("Set run_id to a fresh lowercase identifier (1–48 chars); same value in every task.")
SCHEMAS = {layer: f"{CATALOG}.v2_{RUN_ID}_{layer}" for layer in
           ("bronze", "silver", "gold", "monitoring")}
BRONZE, SILVER, GOLD, MONITORING = [SCHEMAS[x] for x in ("bronze","silver","gold","monitoring")]
CONTEXT = f"{MONITORING}.run_context"

def require(condition, message):
    if not condition:
        raise RuntimeError(message)

def exists(name):
    return spark.catalog.tableExists(name)

def cols_equal(left, right):
    return left.dtypes == right.dtypes

def reconcile(left, right, ignore=()):
    require(cols_equal(left,right), "Column names/order/types differ")
    columns = [x for x in left.columns if x not in ignore]
    l, r = left.select(*columns), right.select(*columns)
    require(l.exceptAll(r).limit(1).count() == 0 and r.exceptAll(l).limit(1).count() == 0,
            "Bidirectional content reconciliation failed")

def table_set(schema):
    return {r["tableName"] for r in spark.sql(f"SHOW TABLES IN {schema}")
            .filter(F.col("isTemporary") == False).collect()}

def persist(df, target, ignore=()):
    # Create once; never overwrite even a failed run. Retry verifies identical business content.
    require(any(target.startswith(s + ".") for s in SCHEMAS.values()), "Refusing non-V2 target")
    if not exists(target):
        df.createOrReplaceTempView("v2_write_stage")
        spark.sql(f"CREATE TABLE IF NOT EXISTS {target} USING DELTA AS SELECT * FROM v2_write_stage")
    actual = spark.table(target)
    reconcile(df, actual, ignore)
    return actual

def primary_key(df, key):
    require(key in df.columns, f"Missing key {key}")
    stats = df.agg(F.count("*").alias("n"),F.count(key).alias("nonnull"),
                   F.countDistinct(key).alias("unique")).first()
    require(stats.n == stats.nonnull == stats.unique, f"Null/duplicate {key}")
    return stats.n

def context():
    require(exists(CONTEXT), "Run setup notebook 00 first")
    rows = spark.table(CONTEXT).collect()
    require(len(rows) == 1 and rows[0].RunID == RUN_ID, "Invalid run context")
    return rows[0]

def stage_ready(name, count):
    target = f"{MONITORING}.{name}"
    require(exists(target), f"Missing prerequisite: {name}")
    df = spark.table(target)
    require(df.count() == count and df.filter((F.col("RunID") != RUN_ID) |
            F.col("RunID").isNull() | (F.col("Status") != "PASS") |
            F.col("Status").isNull()).count() == 0, f"Invalid prerequisite: {name}")

def audit(name, records):
    # Run-local append-once audit: exact business reconciliation on retries.
    rows = [(RUN_ID, str(table), int(source), int(target), "PASS") for table,source,target in records]
    df = spark.createDataFrame(rows, "RunID string, TableName string, SourceRows long, TargetRows long, Status string")
    return persist(df, f"{MONITORING}.{name}")

def inventory(path):
    files = [f for f in dbutils.fs.ls(path) if f.name.lower().endswith(".parquet")]
    actual = {f.name: f for f in files}
    require(len(files) == len(actual) == 23 and set(actual) == {t+".parquet" for t in TABLES},
            "Missing/unexpected Parquet files. Requires complete snapshot.")
    return actual

# COMMAND ----------

ctx = context()
expected = json.loads(ctx.ExpectedCountsJSON)
files = inventory(ctx.SnapshotPath)
records = []
for table in TABLES:
    file = files[table+".parquet"]
    source = spark.read.parquet(file.path)
    require(not {"_run_id","_source_file","_ingested_at"} & set(source.columns), "Reserved source columns")
    original_table = spark.table(f"{CATALOG}.bronze.{table.lower()}")
    expected_schema = [(name, dtype) for name,dtype in original_table.dtypes
                       if name not in {"_run_id","_source_file","_ingested_at"}]
    require(source.dtypes == expected_schema, f"Unexpected source schema drift: {table}")
    count = source.count()
    require(count == expected[table], f"SQL/Parquet count mismatch: {table}")
    enriched = source.withColumn("_ingested_at", F.current_timestamp()).withColumn(
        "_source_file", F.lit(file.path)).withColumn("_run_id",F.lit(RUN_ID))
    actual = persist(enriched, f"{BRONZE}.{table.lower()}", ignore=("_ingested_at",))
    records.append((table,count,actual.count()))
require(table_set(BRONZE)=={t.lower() for t in TABLES}, "Bronze inventory mismatch")
audit("bronze_ingestion_log", records)
print("V2 BRONZE PASSED", sum(x[1] for x in records), "rows across",len(records),"tables")


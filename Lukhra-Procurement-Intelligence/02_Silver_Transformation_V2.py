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
stage_ready("bronze_ingestion_log",23)
sales_df = spark.table(f"{BRONZE}.salestransactions")
contract_products_df = spark.table(f"{BRONZE}.contractproducts")
contracts_df = spark.table(f"{BRONZE}.contracts")
pricing_df = spark.table(f"{BRONZE}.pricinghistory")
for frame,key in [(sales_df,"SalesTransactionID"),(contract_products_df,"ContractProductID"),
                  (contracts_df,"ContractID"),(pricing_df,"PricingHistoryID")]:
    primary_key(frame,key)
require(pricing_df.groupBy("ContractProductID","EffectiveDate").count()
        .filter(F.col("count")>1).limit(1).count()==0,"Ambiguous pricing effective dates")
require(sales_df.filter(F.col("OnTime").isNull() | ~F.col("OnTime").isin(0,1)).limit(1).count()==0,
        "Invalid OnTime encoding")
s = sales_df.alias("s")

cp = contract_products_df.alias("cp")

c = contracts_df.alias("c")

enriched_sales = (
    s.join(
        cp,
        F.col("s.ContractProductID") ==
        F.col("cp.ContractProductID"),
        "left"
    )
    .join(
        c,
        F.col("cp.ContractID") ==
        F.col("c.ContractID"),
        "left"
    )
    .select(
        "s.*",

        F.col("cp.ContractProductID")
         .alias("MatchedContractProductID"),

        F.col("cp.ContractID")
         .alias("LinkedContractID"),

        F.col("cp.ProductID")
         .alias("ContractProductRefID"),

        F.col("cp.ContractPricePence")
         .alias("ContractPricePence"),

        F.col("c.ContractID")
         .alias("MatchedContractID"),

        F.col("c.SupplierID")
         .alias("ContractSupplierID"),

        F.col("c.CustomerID")
         .alias("ContractCustomerID"),

        F.col("c.StartDate")
         .alias("ContractStartDate"),

        F.col("c.EndDate")
         .alias("ContractEndDate"),

        F.col("c.IsActive")
         .alias("ContractIsActive")
    )
)

validated_sales = (
    enriched_sales

    .withColumn(
        "HasContractReference",
        F.col("ContractProductID").isNotNull()
    )

    .withColumn(
        "ContractProductExists",
        F.col("MatchedContractProductID").isNotNull()
    )

    .withColumn(
        "ContractExists",
        F.col("MatchedContractID").isNotNull()
    )

    .withColumn(
        "ProductMatch",
        F.col("ProductID") ==
        F.col("ContractProductRefID")
    )

    .withColumn(
        "SupplierMatch",
        F.col("SupplierID") ==
        F.col("ContractSupplierID")
    )

    .withColumn(
        "CustomerMatch",
        F.col("CustomerID") ==
        F.col("ContractCustomerID")
    )

    .withColumn(
        "ContractDateValid",
        F.col("InvoiceDate").between(
            F.col("ContractStartDate"),
            F.col("ContractEndDate")
        )
    )

    .withColumn(
        "ContractActive",
        F.col("ContractIsActive") == 1
    )
)

rules = [
    "ContractProductExists",
    "ContractExists",
    "ProductMatch",
    "SupplierMatch",
    "CustomerMatch",
    "ContractDateValid",
    "ContractActive"
]

all_rules_pass = reduce(
    lambda a, b: a & b,
    [
        F.coalesce(F.col(rule), F.lit(False))
        for rule in rules
    ]
)

compliance_df = (
    validated_sales
    .withColumn(
        "ContractComplianceStatus",

        F.when(
            ~F.col("HasContractReference"),
            F.lit("UNLINKED")
        )
        .when(
            all_rules_pass,
            F.lit("COMPLIANT")
        )
        .otherwise(
            F.lit("NON_COMPLIANT")
        )
    )
    .withColumn(
        "ContractComplianceFlag",

        F.when(
            F.col("ContractComplianceStatus")
            == "COMPLIANT", 1
        ).otherwise(0)
    )
)

s = compliance_df.alias("s")

p = pricing_df.alias("p")

historical_join = (
    s.join(
        p,
        (
            F.col("s.ContractProductID") ==
            F.col("p.ContractProductID")
        ) &
        (
            F.col("p.EffectiveDate") <=
            F.col("s.InvoiceDate")
        ),
        "left"
    )
    .select(
        "s.*",

        F.col("p.PricingHistoryID")
        .alias("MatchedPricingHistoryID"),

        F.col("p.EffectiveDate")
        .alias("MatchedEffectiveDate"),

        F.col("p.PricePence")
        .alias("HistoricalPricePence"),

        F.col("p.PriceType")
        .alias("HistoricalPriceType")
    )
)

price_window = (
    Window
    .partitionBy("SalesTransactionID")
    .orderBy(
        F.col("MatchedEffectiveDate").desc_nulls_last(),
        F.col("MatchedPricingHistoryID").desc_nulls_last()
    )
)

historical_priced_df = (
    historical_join
    .withColumn(
        "PriceRank",
        F.row_number().over(price_window)
    )
    .filter(F.col("PriceRank") == 1)
    .drop("PriceRank")
)

pricing_coverage_df = (
    historical_priced_df
    .withColumn(
        "PricingCoverageStatus",

        F.when(
            F.col("ContractProductID").isNull(),
            "UNLINKED"
        )
        .when(
            F.col("ContractComplianceStatus") != "COMPLIANT",
            "CONTRACT_VALIDATION_REQUIRED"
        )
        .when(
            F.col("MatchedPricingHistoryID").isNull(),
            "NO_APPLICABLE_HISTORY"
        )
        .when(
            F.col("HistoricalPricePence").isNull() |
            (F.col("HistoricalPricePence") <= 0),
            "INVALID_HISTORICAL_PRICE"
        )
        .otherwise("HISTORICAL_PRICE_AVAILABLE")
    )
)

valid_purchase = (
    (F.col("Quantity") > 0) &
    (F.col("UnitPricePence") > 0)
)

valid_contract = (
    valid_purchase &
    (F.col("ContractComplianceStatus") == "COMPLIANT") &
    (F.col("ContractPricePence") > 0)
)

valid_history = (
    valid_purchase &
    (
        F.col("PricingCoverageStatus") ==
        "HISTORICAL_PRICE_AVAILABLE"
    )
)

variance_df = (
    pricing_coverage_df

    .withColumn(
        "ActualUnitPriceGBP",
        (F.col("UnitPricePence") / 100)
        .cast("decimal(18,2)")
    )

    .withColumn(
        "ContractPPVGBP",
        F.when(
            valid_contract,
            (
                (F.col("UnitPricePence") -
                 F.col("ContractPricePence")) *
                F.col("Quantity") / 100
            ).cast("decimal(18,2)")
        )
    )

    .withColumn(
        "HistoricalPPVGBP",
        F.when(
            valid_history,
            (
                (F.col("UnitPricePence") -
                 F.col("HistoricalPricePence")) *
                F.col("Quantity") / 100
            ).cast("decimal(18,2)")
        )
    )
)

opportunity_df = (
    variance_df

    .withColumn(
        "PriceOpportunityStatus",
        F.when(
            F.col("HistoricalPPVGBP").isNull(),
            "NOT_COMPARABLE"
        )
        .when(
            F.col("HistoricalPPVGBP") > 0,
            "UNFAVOURABLE"
        )
        .when(
            F.col("HistoricalPPVGBP") < 0,
            "FAVOURABLE"
        )
        .otherwise("ON_BENCHMARK")
    )

    .withColumn(
        "PotentialPriceOpportunityGBP",
        F.when(
            F.col("HistoricalPPVGBP").isNull(),
            F.lit(None).cast("decimal(18,2)")
        )
        .when(
            F.col("HistoricalPPVGBP") > 0,
            F.col("HistoricalPPVGBP")
        )
        .otherwise(
            F.lit(0).cast("decimal(18,2)")
        )
    )

    .withColumn(
        "_silver_processed_at",
        F.current_timestamp()
    )
)

require(enriched_sales.count()==sales_df.count(), "Contract join changed row grain")
require(primary_key(opportunity_df,"SalesTransactionID")==sales_df.count(), "Silver row grain mismatch")
# Keep original output schema. Stage is immutable, dynamic timestamp ignored on retry.
silver_df = persist(opportunity_df, f"{SILVER}.sales_enriched", ignore=("_silver_processed_at",))
reconcile(sales_df, silver_df.select(*sales_df.columns))
require(table_set(SILVER)=={"sales_enriched"},"Silver inventory mismatch")
audit("silver_transformation_log", [("sales_enriched",sales_df.count(),silver_df.count())])
print("V2 SILVER PASSED",silver_df.count(), "rows")


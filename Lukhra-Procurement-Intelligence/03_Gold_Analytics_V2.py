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
stage_ready("silver_transformation_log",1)
sales_df = sales = contract_sales = opportunity_sales = spark.table(f"{SILVER}.sales_enriched")
n = primary_key(sales,"SalesTransactionID")
require(n>0,"Empty sales")
# V1 Gold cannot represent non-compliant spend separately. Fail closed until that schema is approved.
require(sales.filter(F.col("ContractComplianceStatus").isNull() |
        ~F.col("ContractComplianceStatus").isin("COMPLIANT","UNLINKED")).count()==0,
        "Non-compliant sales exist: review Gold non-compliant spend design before publication")
products_df = spark.table(f"{BRONZE}.products")
categories_df = spark.table(f"{BRONZE}.productcategories")
customers_df = spark.table(f"{BRONZE}.customers")
sites_df = spark.table(f"{BRONZE}.sites")
contracts_master = spark.table(f"{BRONZE}.contracts")
for frame,key in [(products_df,"ProductID"),(categories_df,"CategoryID"),(customers_df,"CustomerID"),
                  (sites_df,"SiteID"),(contracts_master,"ContractID")]:
    primary_key(frame,key)
executive_kpis = sales_df.agg(

    F.count("*").alias("TotalTransactions"),

    F.countDistinct("SupplierID")
    .alias("TotalSuppliers"),

    F.countDistinct("ProductID")
    .alias("TotalProducts"),

    F.countDistinct("CustomerID")
    .alias("TotalCustomers"),

    F.countDistinct("SiteID")
    .alias("TotalSites"),

    F.sum("Quantity").alias("TotalQuantity"),

    F.sum("NetTotalPence")
    .alias("TotalSpendPence"),

    F.sum(
        F.when(
            F.col("ContractComplianceStatus") == "COMPLIANT",
            F.col("NetTotalPence")
        ).otherwise(0)
    ).alias("CompliantSpendPence"),

    F.sum(
        F.when(
            F.col("ContractComplianceStatus") == "UNLINKED",
            F.col("NetTotalPence")
        ).otherwise(0)
    ).alias("UnlinkedSpendPence"),

    F.count_if(
        F.col("ContractComplianceStatus") == "COMPLIANT"
    ).alias("CompliantTransactions"),

    F.count_if(
        F.col("ContractComplianceStatus") == "UNLINKED"
    ).alias("UnlinkedTransactions")
)

executive_kpis = (
    executive_kpis

    .withColumn(
        "TotalSpendGBP",
        (F.col("TotalSpendPence") / 100)
        .cast("decimal(18,2)")
    )

    .withColumn(
        "CompliantSpendGBP",
        (F.col("CompliantSpendPence") / 100)
        .cast("decimal(18,2)")
    )

    .withColumn(
        "UnlinkedSpendGBP",
        (F.col("UnlinkedSpendPence") / 100)
        .cast("decimal(18,2)")
    )

    .withColumn(
        "TransactionCompliancePct",
        F.round(
            F.col("CompliantTransactions") /
            F.col("TotalTransactions") * 100, 2
        )
    )

    .withColumn(
        "SpendCompliancePct",
        F.round(
            F.col("CompliantSpendPence") /
            F.col("TotalSpendPence") * 100, 2
        )
    )
)

monthly_spend = (
    sales
    .withColumn(
        "MonthStart",
        F.trunc("InvoiceDate", "month")
    )
    .groupBy("MonthStart")
    .agg(
        F.count("*").alias("TotalTransactions"),

        F.countDistinct("SupplierID")
        .alias("TotalSuppliers"),

        F.sum("Quantity")
        .alias("TotalQuantity"),

        F.sum("NetTotalPence")
        .alias("TotalSpendPence"),

        F.sum(
            F.when(
                F.col("ContractComplianceStatus") == "COMPLIANT",
                F.col("NetTotalPence")
            ).otherwise(0)
        ).alias("CompliantSpendPence"),

        F.sum(
            F.when(
                F.col("ContractComplianceStatus") == "UNLINKED",
                F.col("NetTotalPence")
            ).otherwise(0)
        ).alias("UnlinkedSpendPence")
    )
    .orderBy("MonthStart")
)

month_window = Window.orderBy("MonthStart")

monthly_analytics = (
    monthly_spend
    .withColumn(
        "TotalSpendGBP",
        (F.col("TotalSpendPence") / 100)
        .cast("decimal(20,2)")
    )
    .withColumn(
        "CompliantSpendGBP",
        (F.col("CompliantSpendPence") / 100)
        .cast("decimal(20,2)")
    )
    .withColumn(
        "UnlinkedSpendGBP",
        (F.col("UnlinkedSpendPence") / 100)
        .cast("decimal(20,2)")
    )
    .withColumn(
        "SpendCompliancePct",
        F.round(
            F.try_divide(
                F.col("CompliantSpendPence"),
                F.col("TotalSpendPence")
            ) * 100, 2
        )
    )
    .withColumn(
        "PreviousMonthSpendGBP",
        F.lag("TotalSpendGBP", 1).over(month_window)
    )
    .withColumn(
        "PreviousMonth",
        F.lag("MonthStart", 1).over(month_window)
    )
    .withColumn(
        "MoMGrowthPct",
        F.when(
            F.col("PreviousMonth") ==
            F.add_months("MonthStart", -1),
            F.round(
                F.try_divide(
                    F.col("TotalSpendGBP") -
                    F.col("PreviousMonthSpendGBP"),
                    F.col("PreviousMonthSpendGBP")
                ) * 100, 2
            )
        )
    )
)

supplier_summary = (
    sales
    .groupBy("SupplierID")
    .agg(
        F.count("*")
        .alias("TotalTransactions"),

        F.countDistinct("ProductID")
        .alias("TotalProducts"),

        F.countDistinct("CustomerID")
        .alias("TotalCustomers"),

        F.countDistinct("SiteID")
        .alias("TotalSites"),

        F.sum("Quantity")
        .alias("TotalQuantity"),

        F.sum("NetTotalPence")
        .alias("TotalSpendPence"),

        F.sum(
            F.when(
                F.col("ContractComplianceStatus") == "COMPLIANT",
                F.col("NetTotalPence")
            ).otherwise(0)
        ).alias("CompliantSpendPence"),

        F.sum(
            F.when(
                F.col("ContractComplianceStatus") == "UNLINKED",
                F.col("NetTotalPence")
            ).otherwise(0)
        ).alias("UnlinkedSpendPence"),

        F.count_if(
            F.col("ContractComplianceStatus") == "COMPLIANT"
        ).alias("CompliantTransactions"),

        F.count_if(
            F.col("OnTime") == 1
        ).alias("OnTimeTransactions"),

        F.count_if(
            F.col("OnTime") == 0
        ).alias("LateTransactions"),

        F.count_if(
            F.col("OnTime").isin(0, 1)
        ).alias("DeliveryRecords")
    )
)

supplier_analytics = (
    supplier_summary
    .withColumn(
        "TotalSpendGBP",
        (F.col("TotalSpendPence") / 100)
        .cast("decimal(20,2)")
    )
    .withColumn(
        "SpendCompliancePct",
        F.round(
            F.try_divide(
                F.col("CompliantSpendPence"),
                F.col("TotalSpendPence")
            ) * 100, 2
        )
    )
    .withColumn(
        "TransactionCompliancePct",
        F.round(
            F.try_divide(
                F.col("CompliantTransactions"),
                F.col("TotalTransactions")
            ) * 100, 2
        )
    )
    .withColumn(
        "OnTimeDeliveryPct",
        F.round(
            F.try_divide(
                F.col("OnTimeTransactions"),
                F.col("DeliveryRecords")
            ) * 100, 2
        )
    )
    .withColumn(
        "SpendRank",
        F.dense_rank().over(
            Window.orderBy(
                F.desc("TotalSpendPence")
            )
        )
    )
)

category_enriched = (
    sales.alias("s")
    .join(
        products_df.alias("p"),
        F.col("s.ProductID") == F.col("p.ProductID"),
        "left"
    )
    .join(
        categories_df.alias("c"),
        F.col("p.CategoryID") == F.col("c.CategoryID"),
        "left"
    )
    .select(
        "s.*",
        F.col("p.ProductCode"),
        F.col("p.ProductName"),
        F.col("p.CategoryID"),
        F.col("c.MajorCategory"),
        F.col("c.CategoryName"),
        F.col("p.PackSize"),
        F.col("p.Unit")
    )
)

category_kpis = (
    category_enriched
    .groupBy("MajorCategory")
    .agg(
        F.count("*").alias("TotalTransactions"),

        F.countDistinct("SupplierID")
        .alias("TotalSuppliers"),

        F.countDistinct("ProductID")
        .alias("TotalProducts"),

        F.sum("Quantity").alias("TotalQuantity"),

        F.sum("NetTotalPence")
        .alias("TotalSpendPence"),

        F.sum(
            F.when(
                F.col("ContractComplianceStatus") == "COMPLIANT",
                F.col("NetTotalPence")
            ).otherwise(0)
        ).alias("CompliantSpendPence"),

        F.sum(
            F.when(
                F.col("ContractComplianceStatus") == "UNLINKED",
                F.col("NetTotalPence")
            ).otherwise(0)
        ).alias("UnlinkedSpendPence")
    )
    .withColumn(
        "TotalSpendGBP",
        (F.col("TotalSpendPence") / 100)
        .cast("decimal(20,2)")
    )
    .withColumn(
        "CompliantSpendGBP",
        (F.col("CompliantSpendPence") / 100)
        .cast("decimal(20,2)")
    )
    .withColumn(
        "UnlinkedSpendGBP",
        (F.col("UnlinkedSpendPence") / 100)
        .cast("decimal(20,2)")
    )
    .withColumn(
        "SpendCompliancePct",
        F.round(
            F.col("CompliantSpendPence") /
            F.col("TotalSpendPence") * 100,
            2
        )
    )
    .orderBy(F.desc("TotalSpendPence"))
)

customer_site_enriched = (
    sales.alias("s")
    .join(
        customers_df.alias("c"),
        F.col("s.CustomerID") == F.col("c.CustomerID"),
        "left"
    )
    .join(
        sites_df.alias("st"),
        (
            F.col("s.SiteID") == F.col("st.SiteID")
        ) & (
            F.col("s.CustomerID") == F.col("st.CustomerID")
        ),
        "left"
    )
    .select(
        "s.*",

        F.col("c.AccountCode"),
        F.col("c.AccountName").alias("CustomerName"),
        F.col("c.GroupID"),
        F.col("c.LegalEntityID"),
        F.col("c.Region").alias("CustomerRegion"),

        F.col("st.SiteName"),
        F.col("st.Region").alias("SiteRegion"),
        F.col("st.Capacity").alias("SiteCapacity")
    )
)

customer_kpis = (
    customer_site_enriched
    .groupBy(
        "CustomerID",
        "CustomerName",
        "AccountCode",
        "CustomerRegion"
    )
    .agg(
        F.count("*").alias("TotalTransactions"),

        F.countDistinct("SiteID")
        .alias("ActiveSites"),

        F.countDistinct("SupplierID")
        .alias("ActiveSuppliers"),

        F.countDistinct("ProductID")
        .alias("UniqueProducts"),

        F.sum("Quantity")
        .alias("TotalQuantity"),

        F.sum("NetTotalPence")
        .alias("TotalSpendPence"),

        F.sum(
            F.when(
                F.col("ContractComplianceStatus")
                == "COMPLIANT",
                F.col("NetTotalPence")
            ).otherwise(0)
        ).alias("CompliantSpendPence"),

        F.sum(
            F.when(
                F.col("ContractComplianceStatus")
                == "UNLINKED",
                F.col("NetTotalPence")
            ).otherwise(0)
        ).alias("UnlinkedSpendPence"),

        F.count_if(F.col("OnTime") == 1)
        .alias("OnTimeTransactions"),

        F.count_if(F.col("OnTime") == 0)
        .alias("LateTransactions")
    )
    .withColumn(
        "TotalSpendGBP",
        (F.col("TotalSpendPence") / 100)
        .cast("decimal(18,2)")
    )
    .withColumn(
        "SpendCompliancePct",
        F.round(
            F.try_divide(
                F.col("CompliantSpendPence"),
                F.col("TotalSpendPence")
            ) * 100, 2
        )
    )
    .withColumn(
        "OnTimeDeliveryPct",
        F.round(
            F.try_divide(
                F.col("OnTimeTransactions"),
                F.col("OnTimeTransactions") +
                F.col("LateTransactions")
            ) * 100, 2
        )
    )
)

site_kpis = (
    customer_site_enriched
    .groupBy(
        "SiteID",
        "SiteName",
        "CustomerID",
        "CustomerName",
        "SiteRegion",
        "SiteCapacity"
    )
    .agg(
        F.count("*").alias("TotalTransactions"),

        F.countDistinct("SupplierID")
        .alias("ActiveSuppliers"),

        F.countDistinct("ProductID")
        .alias("UniqueProducts"),

        F.sum("Quantity")
        .alias("TotalQuantity"),

        F.sum("NetTotalPence")
        .alias("TotalSpendPence"),

        F.sum(
            F.when(
                F.col("ContractComplianceStatus")
                == "COMPLIANT",
                F.col("NetTotalPence")
            ).otherwise(0)
        ).alias("CompliantSpendPence"),

        F.sum(
            F.when(
                F.col("ContractComplianceStatus")
                == "UNLINKED",
                F.col("NetTotalPence")
            ).otherwise(0)
        ).alias("UnlinkedSpendPence"),

        F.count_if(F.col("OnTime") == 1)
        .alias("OnTimeTransactions"),

        F.count_if(F.col("OnTime") == 0)
        .alias("LateTransactions")
    )
    .withColumn(
        "TotalSpendGBP",
        (F.col("TotalSpendPence") / 100)
        .cast("decimal(20,2)")
    )
    .withColumn(
        "SpendCompliancePct",
        F.round(
            F.try_divide(
                F.col("CompliantSpendPence"),
                F.col("TotalSpendPence")
            ) * 100, 2
        )
    )
    .withColumn(
        "OnTimeDeliveryPct",
        F.round(
            F.try_divide(
                F.col("OnTimeTransactions"),
                F.col("OnTimeTransactions") +
                F.col("LateTransactions")
            ) * 100, 2
        )
    )
)

regional_kpis = (
    customer_site_enriched
    .groupBy("SiteRegion")
    .agg(
        F.count("*").alias("TotalTransactions"),

        F.countDistinct("CustomerID")
        .alias("ActiveCustomers"),

        F.countDistinct("SiteID")
        .alias("ActiveSites"),

        F.countDistinct("SupplierID")
        .alias("ActiveSuppliers"),

        F.countDistinct("ProductID")
        .alias("UniqueProducts"),

        F.sum("Quantity")
        .alias("TotalQuantity"),

        F.sum("NetTotalPence")
        .alias("TotalSpendPence"),

        F.sum(
            F.when(
                F.col("ContractComplianceStatus")
                == "COMPLIANT",
                F.col("NetTotalPence")
            ).otherwise(0)
        ).alias("CompliantSpendPence"),

        F.sum(
            F.when(
                F.col("ContractComplianceStatus")
                == "UNLINKED",
                F.col("NetTotalPence")
            ).otherwise(0)
        ).alias("UnlinkedSpendPence"),

        F.count_if(F.col("OnTime") == 1)
        .alias("OnTimeTransactions"),

        F.count_if(F.col("OnTime") == 0)
        .alias("LateTransactions")
    )
    .withColumn(
        "TotalSpendGBP",
        (F.col("TotalSpendPence") / 100)
        .cast("decimal(20,2)")
    )
    .withColumn(
        "SpendCompliancePct",
        F.round(
            F.try_divide(
                F.col("CompliantSpendPence"),
                F.col("TotalSpendPence")
            ) * 100, 2
        )
    )
    .withColumn(
        "OnTimeDeliveryPct",
        F.round(
            F.try_divide(
                F.col("OnTimeTransactions"),
                F.col("OnTimeTransactions") +
                F.col("LateTransactions")
            ) * 100, 2
        )
    )
)

contract_enriched = (
    contract_sales
    .filter(
        F.col("ContractComplianceStatus") == "COMPLIANT"
    )
    .alias("s")
    .join(
        contracts_master.alias("c"),
        F.col("s.MatchedContractID") ==
        F.col("c.ContractID"),
        "left"
    )
    .select(
        "s.*",
        F.col("c.ContractNumber"),
        F.col("c.ContractName")
    )
)

contract_kpis = (
    contract_enriched
    .groupBy(
        "MatchedContractID",
        "ContractNumber",
        "ContractName",
        "ContractSupplierID",
        "ContractCustomerID",
        "ContractStartDate",
        "ContractEndDate",
        "ContractIsActive"
    )
    .agg(
        F.count("*").alias("TotalTransactions"),

        F.countDistinct("ProductID")
        .alias("ActiveProducts"),

        F.countDistinct("SiteID")
        .alias("ActiveSites"),

        F.sum("Quantity")
        .alias("TotalQuantity"),

        F.sum("NetTotalPence")
        .alias("TotalSpendPence"),

        F.count_if(
            F.col("PricingCoverageStatus") ==
            "HISTORICAL_PRICE_AVAILABLE"
        ).alias("HistoricalPriceAvailable"),

        F.count_if(
            F.col("PricingCoverageStatus") ==
            "NO_APPLICABLE_HISTORY"
        ).alias("NoApplicableHistory"),

        F.count_if(F.col("OnTime") == 1)
        .alias("OnTimeTransactions"),

        F.count_if(F.col("OnTime") == 0)
        .alias("LateTransactions")
    )
    .withColumnRenamed(
        "MatchedContractID", "ContractID"
    )
    .withColumn(
        "TotalSpendGBP",
        (F.col("TotalSpendPence") / 100)
        .cast("decimal(20,2)")
    )
    .withColumn(
        "HistoricalPriceCoveragePct",
        F.round(
            F.try_divide(
                F.col("HistoricalPriceAvailable"),
                F.col("TotalTransactions")
            ) * 100, 2
        )
    )
    .withColumn(
        "OnTimeDeliveryPct",
        F.round(
            F.try_divide(
                F.col("OnTimeTransactions"),
                F.col("OnTimeTransactions") +
                F.col("LateTransactions")
            ) * 100, 2
        )
    )
)

opportunity_kpis = (
    opportunity_sales
    .select(
        "SalesTransactionID",
        "InvoiceNumber",
        "InvoiceDate",
        "SupplierID",
        "ProductID",
        "CustomerID",
        "SiteID",
        "MatchedContractID",
        "Quantity",
        "UnitPricePence",
        "ContractPricePence",
        "HistoricalPricePence",
        "NetTotalPence",
        "ContractComplianceStatus",
        "PricingCoverageStatus",
        "PriceOpportunityStatus",
        "ContractPPVGBP",
        "HistoricalPPVGBP",
        "PotentialPriceOpportunityGBP"
    )
    .withColumnRenamed(
        "MatchedContractID", "ContractID"
    )
    .withColumn(
        "TotalSpendGBP",
        (F.col("NetTotalPence") / 100)
        .cast("decimal(20,2)")
    )
    .withColumn(
        "OpportunityFlag",
        F.when(
            F.col("PriceOpportunityStatus") ==
            "UNFAVOURABLE", 1
        ).otherwise(0)
    )
    .withColumn(
        "ComparableFlag",
        F.when(
            F.col("PriceOpportunityStatus") ==
            "NOT_COMPARABLE", 0
        ).otherwise(1)
    )
)

require(primary_key(category_enriched,"SalesTransactionID")==n,"Category enrichment grain")
require(category_enriched.filter(F.col("MajorCategory").isNull()).count()==0,"Unmatched category")
require(primary_key(customer_site_enriched,"SalesTransactionID")==n,"Customer/site enrichment grain")
require(customer_site_enriched.filter(F.col("CustomerName").isNull()|F.col("SiteRegion").isNull()|
    F.col("SiteName").isNull()).count()==0,"Unmatched customer/site")
compliant = sales.filter(F.col("ContractComplianceStatus")=="COMPLIANT")
require(primary_key(contract_enriched,"SalesTransactionID")==compliant.count(),"Contract enrichment grain")
require(contract_enriched.filter(F.col("ContractName").isNull()|F.col("ContractNumber").isNull()).count()==0,
        "Unmatched contract descriptions")
frames = dict(zip(GOLD_KEYS,[executive_kpis,monthly_analytics,supplier_analytics,category_kpis,
    customer_kpis,site_kpis,regional_kpis,contract_kpis,opportunity_kpis]))
records=[]
for table, frame in frames.items():
    key=GOLD_KEYS[table]
    source_n=primary_key(frame,key) if key else frame.count()
    require(source_n>0 and (key is not None or source_n==1),f"Invalid grain: {table}")
    actual=persist(frame,f"{GOLD}.{table}")
    records.append((table,source_n,actual.count()))
require(table_set(GOLD)==expected_gold_tables,"Gold inventory mismatch")
audit("gold_analytics_log",records)
print("V2 GOLD PASSED",len(records),"tables")


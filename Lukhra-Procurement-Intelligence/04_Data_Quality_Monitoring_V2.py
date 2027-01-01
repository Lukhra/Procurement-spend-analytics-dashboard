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
stage_ready("silver_transformation_log",1)
stage_ready("gold_analytics_log",9)
dq_run_id = RUN_ID
dq_results = []
# Ignore existing retry artifacts only in the prerequisite table-count rule.


# Original DQ cell 1
layer_inventory = []

for layer in ["bronze", "silver", "gold", "monitoring"]:

    tables = spark.sql(
        f"SHOW TABLES IN {SCHEMAS[layer]}"
    ).filter(
        F.col("isTemporary") == False
    )

    layer_inventory.append({
        "Layer": layer.upper(),
        "TotalTables": tables.filter(~F.col("tableName").isin("data_quality_log","release_manifest")).count() if layer == "monitoring" else tables.count()
    })

inventory_df = spark.createDataFrame(
    layer_inventory
)

display(inventory_df)

for row in inventory_df.collect():
    print(
        f"{row['Layer']}: "
        f"{row['TotalTables']} tables"
    )

print("PIPELINE INVENTORY COMPLETED")

# Original DQ cell 2
def validate_rule(
    layer,
    table_name,
    rule_name,
    expected,
    actual,
    severity="CRITICAL"
):

    status = (
        "PASS" if actual == expected else "FAIL"
    )

    result = {
        "RunID": dq_run_id,
        "Layer": layer.upper(),
        "TableName": table_name,
        "RuleName": rule_name,
        "ExpectedValue": str(expected),
        "ActualValue": str(actual),
        "Severity": severity,
        "ValidationStatus": status,
        "ValidationTimestamp": datetime.now(
            timezone.utc
        )
    }

    dq_results.append(result)

    print(
        f"[{status}] {layer.upper()} | "
        f"{table_name} | {rule_name} | "
        f"Expected: {expected} | Actual: {actual}"
    )

    return status


print("DATA QUALITY VALIDATION FUNCTION READY")

# Original DQ cell 3
expected_inventory = {
    "BRONZE": 23,
    "SILVER": 1,
    "GOLD": 9,
    "MONITORING": 4
}

for row in inventory_df.collect():

    layer = row["Layer"]

    validate_rule(
        layer=layer,
        table_name="SCHEMA_INVENTORY",
        rule_name="EXPECTED_TABLE_COUNT",
        expected=expected_inventory[layer],
        actual=row["TotalTables"]
    )

print("\nTotal DQ rules executed:", len(dq_results))

print("INVENTORY QUALITY CHECKS COMPLETED")

# Original DQ cell 4
bronze_source_path = ctx.SnapshotPath

bronze_files = [
    file for file in dbutils.fs.ls(bronze_source_path)
    if file.name.lower().endswith(".parquet")
]

bronze_tables = {
    row["tableName"]
    for row in spark.sql(
        f"SHOW TABLES IN {BRONZE}"
    ).filter(
        F.col("isTemporary") == False
    ).collect()
}

print("===== BRONZE SOURCE INVENTORY =====")

for file in bronze_files:
    print(file.name)

print("\nSource files:", len(bronze_files))
print("Bronze tables:", len(bronze_tables))

validate_rule(
    layer="BRONZE",
    table_name="SOURCE_INVENTORY",
    rule_name="SOURCE_FILE_COUNT",
    expected=23,
    actual=len(bronze_files)
)

source_table_names = {
    file.name[:-8].lower()
    for file in bronze_files
}

validate_rule(
    layer="BRONZE",
    table_name="SOURCE_INVENTORY",
    rule_name="MISSING_TARGET_TABLES",
    expected=0,
    actual=len(source_table_names - bronze_tables)
)

validate_rule(
    layer="BRONZE",
    table_name="SOURCE_INVENTORY",
    rule_name="UNEXPECTED_TARGET_TABLES",
    expected=0,
    actual=len(bronze_tables - source_table_names)
)

print("BRONZE SOURCE DISCOVERY COMPLETED")

# Original DQ cell 5
total_source_rows = 0
total_bronze_rows = 0

for file in sorted(
    bronze_files, key=lambda x: x.name
):

    table_name = file.name[:-8].lower()

    source_count = spark.read.parquet(
        file.path
    ).count()

    total_source_rows += source_count

    if table_name not in bronze_tables:

        validate_rule(
            layer="BRONZE",
            table_name=table_name,
            rule_name="SOURCE_TARGET_ROW_COUNT",
            expected=source_count,
            actual="TABLE_MISSING"
        )

        continue

    target_count = spark.table(
        f"{BRONZE}.{table_name}"
    ).count()

    total_bronze_rows += target_count

    validate_rule(
        layer="BRONZE",
        table_name=table_name,
        rule_name="SOURCE_TARGET_ROW_COUNT",
        expected=source_count,
        actual=target_count
    )

validate_rule(
    layer="BRONZE",
    table_name="ALL_BRONZE_TABLES",
    rule_name="TOTAL_ROW_RECONCILIATION",
    expected=total_source_rows,
    actual=total_bronze_rows
)

print("\n===== BRONZE RECONCILIATION SUMMARY =====")

print("Source rows:", total_source_rows)
print("Bronze rows:", total_bronze_rows)
print("Row difference:",
      total_source_rows - total_bronze_rows)

print("Total DQ rules executed:", len(dq_results))

print("BRONZE RECONCILIATION COMPLETED")

# Original DQ cell 6
bronze_schema_inventory = []

for table_name in sorted(bronze_tables):

    df = spark.table(
        f"{BRONZE}.{table_name}"
    )

    business_columns = [
        column for column in df.columns
        if not column.startswith("_")
    ]

    id_columns = [
        column for column in business_columns
        if column.lower().endswith("id")
    ]

    bronze_schema_inventory.append({
        "TableName": table_name,
        "BusinessColumns": ", ".join(business_columns),
        "CandidateKeyColumns": ", ".join(id_columns)
    })

    print(f"\nTABLE: {table_name}")
    print("Columns:", business_columns)
    print("Candidate keys:", id_columns)

print("\nBRONZE SCHEMA DISCOVERY COMPLETED")

# Original DQ cell 7
def validate_primary_key(
    layer,
    table_name,
    key_columns
):

    full_name = (
        f"{SCHEMAS[layer.lower()]}.{table_name}"
    )

    df = spark.table(full_name)

    missing_columns = [
        key for key in key_columns
        if key not in df.columns
    ]

    validate_rule(
        layer,
        table_name,
        "PRIMARY_KEY_COLUMNS_EXIST",
        0,
        len(missing_columns)
    )

    if missing_columns:
        return

    null_condition = F.lit(False)

    for key in key_columns:
        null_condition = (
            null_condition | F.col(key).isNull()
        )

    null_keys = df.filter(
        null_condition
    ).count()

    total_rows = df.count()

    unique_keys = df.select(
        *key_columns
    ).distinct().count()

    duplicate_keys = total_rows - unique_keys

    validate_rule(
        layer,
        table_name,
        "PRIMARY_KEY_NULL_COUNT",
        0,
        null_keys
    )

    validate_rule(
        layer,
        table_name,
        "PRIMARY_KEY_DUPLICATE_COUNT",
        0,
        duplicate_keys
    )


print("PRIMARY KEY VALIDATION ENGINE READY")

# Original DQ cell 8
primary_key_registry = {
    "salestransactions": ["SalesTransactionID"],
    "contracts": ["ContractID"],
    "contractproducts": ["ContractProductID"],
    "products": ["ProductID"],
    "productcategories": ["CategoryID"],
    "customers": ["CustomerID"],
    "sites": ["SiteID"]
}

print("===== PRIMARY KEY REGISTRY =====")

for table_name, keys in primary_key_registry.items():
    print(f"{table_name}: {keys}")

print("Registered tables:", len(primary_key_registry))
print("PRIMARY KEY REGISTRY READY")

# Original DQ cell 9
for table_name, key_columns in primary_key_registry.items():

    validate_primary_key(
        layer="BRONZE",
        table_name=table_name,
        key_columns=key_columns
    )

print("\n===== DATA QUALITY SUMMARY =====")

passed_rules = sum(
    r["ValidationStatus"] == "PASS"
    for r in dq_results
)

failed_rules = sum(
    r["ValidationStatus"] == "FAIL"
    for r in dq_results
)

print("Total DQ rules:", len(dq_results))
print("Passed rules:", passed_rules)
print("Failed rules:", failed_rules)

print("PRIMARY KEY VALIDATION COMPLETED")

# Original DQ cell 10
def validate_foreign_key(
    child_table,
    parent_table,
    child_key,
    parent_key,
    allow_null=False,
    layer="BRONZE"
):

    schema = SCHEMAS[layer.lower()]

    child_df = spark.table(
        f"{schema}.{child_table}"
    )

    parent_df = spark.table(
        f"{schema}.{parent_table}"
    )

    relationship = (
        f"{child_key}_TO_"
        f"{parent_table}_{parent_key}"
    )

    missing_columns = (
        int(child_key not in child_df.columns)
        + int(parent_key not in parent_df.columns)
    )

    validate_rule(
        layer,
        child_table,
        f"FK_COLUMNS_EXIST_{relationship}",
        0,
        missing_columns
    )

    if missing_columns:
        return

    null_count = child_df.filter(
        F.col(child_key).isNull()
    ).count()

    if not allow_null:

        validate_rule(
            layer,
            child_table,
            f"FK_NULL_COUNT_{relationship}",
            0,
            null_count
        )

    child_keys = child_df.filter(
        F.col(child_key).isNotNull()
    )

    parent_keys = parent_df.select(
        F.col(parent_key).alias("_parent_key")
    ).distinct()

    orphan_count = child_keys.join(
        parent_keys,
        child_keys[child_key]
        == parent_keys["_parent_key"],
        "left_anti"
    ).count()

    validate_rule(
        layer,
        child_table,
        f"FK_ORPHAN_COUNT_{relationship}",
        0,
        orphan_count
    )

    print("Nullable foreign key:", allow_null)
    print("NULL references:", null_count)
    print("Orphan records:", orphan_count)


print("FOREIGN KEY VALIDATION ENGINE READY")

# Original DQ cell 11
foreign_key_registry = [

    ("salestransactions", "products",
     "ProductID", "ProductID", False),

    ("salestransactions", "customers",
     "CustomerID", "CustomerID", False),

    ("salestransactions", "sites",
     "SiteID", "SiteID", False),

    ("salestransactions", "contractproducts",
     "ContractProductID", "ContractProductID", True),

    ("contractproducts", "contracts",
     "ContractID", "ContractID", False),

    ("products", "productcategories",
     "CategoryID", "CategoryID", False),

    ("sites", "customers",
     "CustomerID", "CustomerID", False)
]

for relationship in foreign_key_registry:

    validate_foreign_key(*relationship)

print("\n===== DATA QUALITY SUMMARY =====")

passed_rules = sum(
    r["ValidationStatus"] == "PASS"
    for r in dq_results
)

failed_rules = sum(
    r["ValidationStatus"] == "FAIL"
    for r in dq_results
)

print("Total DQ rules:", len(dq_results))
print("Passed rules:", passed_rules)
print("Failed rules:", failed_rules)

print("FOREIGN KEY VALIDATION COMPLETED")

# Original DQ cell 12
bronze_sales = spark.table(
    f"{BRONZE}.salestransactions"
)

silver_sales = spark.table(
    f"{SILVER}.sales_enriched"
)

bronze_count = bronze_sales.count()
silver_count = silver_sales.count()

validate_rule(
    "SILVER",
    "sales_enriched",
    "BRONZE_SILVER_ROW_COUNT",
    bronze_count,
    silver_count
)

validate_primary_key(
    "SILVER",
    "sales_enriched",
    ["SalesTransactionID"]
)

bronze_keys = bronze_sales.select(
    "SalesTransactionID"
)

silver_keys = silver_sales.select(
    "SalesTransactionID"
)

missing_transactions = bronze_keys.join(
    silver_keys,
    "SalesTransactionID",
    "left_anti"
).count()

unexpected_transactions = silver_keys.join(
    bronze_keys,
    "SalesTransactionID",
    "left_anti"
).count()

validate_rule(
    "SILVER",
    "sales_enriched",
    "MISSING_TRANSACTIONS",
    0,
    missing_transactions
)

validate_rule(
    "SILVER",
    "sales_enriched",
    "UNEXPECTED_TRANSACTIONS",
    0,
    unexpected_transactions
)

print("BRONZE SILVER TRANSACTION VALIDATION COMPLETED")

# Original DQ cell 13
# 1. Financial reconciliation

for column in ["Quantity", "NetTotalPence"]:

    bronze_total = bronze_sales.agg(
        F.sum(column)
    ).first()[0]

    silver_total = silver_sales.agg(
        F.sum(column)
    ).first()[0]

    validate_rule(
        "SILVER",
        "sales_enriched",
        f"RECONCILIATION_{column.upper()}",
        bronze_total,
        silver_total
    )


# 2. Original business column integrity

original_columns = [
    column for column in bronze_sales.columns
    if not column.startswith("_")
]

missing_columns = [
    column for column in original_columns
    if column not in silver_sales.columns
]

validate_rule(
    "SILVER",
    "sales_enriched",
    "ORIGINAL_COLUMNS_MISSING",
    0,
    len(missing_columns)
)

if not missing_columns:

    missing_original_rows = bronze_sales.select(
        *original_columns
    ).exceptAll(
        silver_sales.select(*original_columns)
    ).count()

    unexpected_original_rows = silver_sales.select(
        *original_columns
    ).exceptAll(
        bronze_sales.select(*original_columns)
    ).count()

    validate_rule(
        "SILVER",
        "sales_enriched",
        "ORIGINAL_ROWS_MISSING_OR_CHANGED",
        0,
        missing_original_rows
    )

    validate_rule(
        "SILVER",
        "sales_enriched",
        "ORIGINAL_ROWS_UNEXPECTED_OR_CHANGED",
        0,
        unexpected_original_rows
    )


# 3. Mandatory field completeness

mandatory_columns = [
    "SalesTransactionID",
    "InvoiceNumber",
    "InvoiceDate",
    "ProductID",
    "SupplierID",
    "CustomerID",
    "SiteID",
    "Quantity",
    "UnitPricePence",
    "NetTotalPence",
    "OnTime"
]

for column in mandatory_columns:

    null_count = silver_sales.filter(
        F.col(column).isNull()
    ).count()

    validate_rule(
        "SILVER",
        "sales_enriched",
        f"NULL_COUNT_{column.upper()}",
        0,
        null_count
    )


# 4. Data quality summary

passed_rules = sum(
    r["ValidationStatus"] == "PASS"
    for r in dq_results
)

failed_rules = sum(
    r["ValidationStatus"] == "FAIL"
    for r in dq_results
)

print("\n===== DATA QUALITY SUMMARY =====")
print("Total DQ rules:", len(dq_results))
print("Passed rules:", passed_rules)
print("Failed rules:", failed_rules)

print("SILVER INTEGRITY VALIDATION COMPLETED")

# Original DQ cell 14
independent_rules = {

    "ContractProductExists":
        F.col("MatchedContractProductID").isNotNull(),

    "ContractExists":
        F.col("MatchedContractID").isNotNull(),

    "ProductMatch":
        F.col("ProductID") ==
        F.col("ContractProductRefID"),

    "SupplierMatch":
        F.col("SupplierID") ==
        F.col("ContractSupplierID"),

    "CustomerMatch":
        F.col("CustomerID") ==
        F.col("ContractCustomerID"),

    "ContractDateValid":
        F.col("InvoiceDate").between(
            F.col("ContractStartDate"),
            F.col("ContractEndDate")
        ),

    "ContractActive":
        F.col("ContractIsActive").cast("boolean")
}

linked_sales = silver_sales.filter(
    F.col("ContractProductID").isNotNull()
)

for rule_name, expression in independent_rules.items():

    expected_flag = F.coalesce(
        expression.cast("boolean"),
        F.lit(False)
    )

    actual_flag = F.col(
        rule_name
    ).cast("boolean")

    mismatch_count = linked_sales.filter(
        ~expected_flag.eqNullSafe(actual_flag)
    ).count()

    validate_rule(
        "SILVER",
        "sales_enriched",
        f"BUSINESS_RULE_{rule_name.upper()}",
        0,
        mismatch_count
    )

print("INDEPENDENT CONTRACT RULE VALIDATION COMPLETED")

# Original DQ cell 15
# 1. Independently calculate compliance status

all_rules_valid = F.lit(True)

for expression in independent_rules.values():

    all_rules_valid = (
        all_rules_valid &
        F.coalesce(
            expression.cast("boolean"),
            F.lit(False)
        )
    )

compliance_check = silver_sales.withColumn(
    "ExpectedComplianceStatus",

    F.when(
        F.col("ContractProductID").isNull(),
        "UNLINKED"
    ).when(
        all_rules_valid,
        "COMPLIANT"
    ).otherwise(
        "NON_COMPLIANT"
    )
)

# 2. Compare calculated and stored status

status_mismatches = compliance_check.filter(
    ~F.col("ExpectedComplianceStatus").eqNullSafe(
        F.col("ContractComplianceStatus")
    )
).count()

validate_rule(
    "SILVER",
    "sales_enriched",
    "CONTRACT_COMPLIANCE_STATUS_ACCURACY",
    0,
    status_mismatches
)

# 3. Business classification summary

compliance_summary = compliance_check.groupBy(
    "ExpectedComplianceStatus"
).agg(

    F.count("*").alias("Transactions"),

    F.sum("NetTotalPence").alias(
        "TotalSpendPence"
    )

).withColumn(
    "TotalSpendGBP",
    (F.col("TotalSpendPence") / 100)
    .cast("decimal(20,2)")
)

display(compliance_summary)

# 4. Reconcile classification totals

classified_totals = compliance_summary.agg(
    F.sum("Transactions").alias("Rows"),
    F.sum("TotalSpendPence").alias("Spend")
).first()

validate_rule(
    "SILVER",
    "sales_enriched",
    "COMPLIANCE_TRANSACTION_RECONCILIATION",
    silver_sales.count(),
    classified_totals["Rows"]
)

validate_rule(
    "SILVER",
    "sales_enriched",
    "COMPLIANCE_SPEND_RECONCILIATION",
    silver_sales.agg(
        F.sum("NetTotalPence")
    ).first()[0],
    classified_totals["Spend"]
)

# 5. Cumulative DQ summary

passed_rules = sum(
    r["ValidationStatus"] == "PASS"
    for r in dq_results
)

failed_rules = sum(
    r["ValidationStatus"] == "FAIL"
    for r in dq_results
)

print("\n===== DATA QUALITY SUMMARY =====")
print("Total DQ rules:", len(dq_results))
print("Passed rules:", passed_rules)
print("Failed rules:", failed_rules)

print("CONTRACT BUSINESS VALIDATION COMPLETED")

# Original DQ cell 16
ppv_check = silver_sales.withColumn(

    "ExpectedContractPPVGBP",

    F.when((F.col("Quantity")>0)&(F.col("UnitPricePence")>0)&(F.col("ContractComplianceStatus")=="COMPLIANT")&(F.col("ContractPricePence")>0), ((F.col("UnitPricePence").cast("decimal(20,0)")-F.col("ContractPricePence"))*F.col("Quantity")/100).cast("decimal(20,2)"))

).withColumn(

    "ExpectedHistoricalPPVGBP",

    F.when((F.col("Quantity")>0)&(F.col("UnitPricePence")>0)&(F.col("PricingCoverageStatus")=="HISTORICAL_PRICE_AVAILABLE"), ((F.col("UnitPricePence").cast("decimal(20,0)")-F.col("HistoricalPricePence"))*F.col("Quantity")/100).cast("decimal(20,2)"))
)

ppv_rules = [
    ("ExpectedContractPPVGBP", "ContractPPVGBP"),
    ("ExpectedHistoricalPPVGBP", "HistoricalPPVGBP")
]

for expected_column, actual_column in ppv_rules:

    mismatch_count = ppv_check.filter(

        ~F.col(expected_column).eqNullSafe(
            F.col(actual_column)
        )

    ).count()

    validate_rule(
        "SILVER",
        "sales_enriched",
        f"ACCURACY_{actual_column.upper()}",
        0,
        mismatch_count
    )

print("INDEPENDENT PPV VALIDATION COMPLETED")

# Original DQ cell 17
opportunity_check = ppv_check.withColumn(

    "ExpectedOpportunityStatus",

    F.when(
        F.col("ExpectedHistoricalPPVGBP").isNull(),
        "NOT_COMPARABLE"
    ).when(
        F.col("ExpectedHistoricalPPVGBP") > 0,
        "UNFAVOURABLE"
    ).when(
        F.col("ExpectedHistoricalPPVGBP") < 0,
        "FAVOURABLE"
    ).otherwise(
        "ON_BENCHMARK"
    )

).withColumn(

    "ExpectedOpportunityGBP",

    F.when(
        F.col("ExpectedHistoricalPPVGBP").isNull(),
        F.lit(None).cast("decimal(20,2)")
    ).when(
        F.col("ExpectedHistoricalPPVGBP") > 0,
        F.col("ExpectedHistoricalPPVGBP")
    ).otherwise(
        F.lit(0).cast("decimal(20,2)")
    )
)

opportunity_rules = [
    ("ExpectedOpportunityStatus",
     "PriceOpportunityStatus"),

    ("ExpectedOpportunityGBP",
     "PotentialPriceOpportunityGBP")
]

for expected_column, actual_column in opportunity_rules:

    mismatch_count = opportunity_check.filter(

        ~F.col(expected_column).eqNullSafe(
            F.col(actual_column)
        )

    ).count()

    validate_rule(
        "SILVER",
        "sales_enriched",
        f"ACCURACY_{actual_column.upper()}",
        0,
        mismatch_count
    )

opportunity_summary = opportunity_check.groupBy(
    "ExpectedOpportunityStatus"
).agg(

    F.count("*").alias("Transactions"),

    F.sum("ExpectedOpportunityGBP").alias(
        "PotentialOpportunityGBP"
    )
)

display(opportunity_summary)

expected_total = opportunity_check.agg(
    F.sum("ExpectedOpportunityGBP")
).first()[0]

actual_total = silver_sales.agg(
    F.sum("PotentialPriceOpportunityGBP")
).first()[0]

validate_rule(
    "SILVER",
    "sales_enriched",
    "TOTAL_OPPORTUNITY_RECONCILIATION",
    expected_total,
    actual_total
)

print("\n===== DATA QUALITY SUMMARY =====")

print("Potential opportunity GBP:", actual_total)

print("Total DQ rules:", len(dq_results))

print("Passed rules:", sum(
    r["ValidationStatus"] == "PASS"
    for r in dq_results
))

print("Failed rules:", sum(
    r["ValidationStatus"] == "FAIL"
    for r in dq_results
))

print("PROCUREMENT OPPORTUNITY VALIDATION COMPLETED")

# Original DQ cell 18
silver_baseline = silver_sales.agg(

    F.count("*").alias("TotalTransactions"),

    F.sum("Quantity").alias("TotalQuantity"),

    F.sum("NetTotalPence").alias("TotalSpendPence"),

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

    F.sum(
        F.when(
            F.col("ContractComplianceStatus") == "COMPLIANT",
            1
        ).otherwise(0)
    ).alias("CompliantTransactions"),

    F.sum(
        F.when(F.col("OnTime") == 1, 1).otherwise(0)
    ).alias("OnTimeTransactions"),

    F.sum(
        F.when(F.col("OnTime") == 0, 1).otherwise(0)
    ).alias("LateTransactions"),

    F.sum("ContractPPVGBP").alias("ContractPPVGBP"),

    F.sum("HistoricalPPVGBP").alias("HistoricalPPVGBP"),

    F.sum("PotentialPriceOpportunityGBP").alias(
        "PotentialOpportunityGBP"
    )

).first().asDict()

print("===== SILVER FINANCIAL BASELINE =====")

for metric, value in silver_baseline.items():
    print(f"{metric}: {value}")

print("SILVER FINANCIAL BASELINE READY")

# Original DQ cell 19
gold_tables = [

    "executive_kpis",
    "monthly_spend",
    "supplier_intelligence",
    "category_performance",
    "customer_performance",
    "site_performance",
    "regional_performance",
    "contract_performance",
    "procurement_opportunities"
]

gold_schema_registry = {}

for table_name in gold_tables:

    df = spark.table(
        f"{GOLD}.{table_name}"
    )

    gold_schema_registry[table_name] = df.columns

    print("\n" + "=" * 60)

    print("TABLE:", table_name)

    print("ROWS:", df.count())

    print("COLUMNS:", df.columns)

print("\nGOLD SCHEMA DISCOVERY COMPLETED")

# Original DQ cell 20
def validate_gold_metrics(
    table_name,
    metric_mapping
):

    df = spark.table(
        f"{GOLD}.{table_name}"
    )

    print(f"\n===== GOLD: {table_name} =====")

    for gold_column, baseline_metric in metric_mapping.items():

        if gold_column not in df.columns:

            validate_rule(
                "GOLD",
                table_name,
                f"RECONCILIATION_{gold_column.upper()}",
                silver_baseline[baseline_metric],
                "COLUMN_MISSING"
            )

            continue

        actual_value = df.agg(
            F.sum(gold_column)
        ).first()[0]

        expected_value = silver_baseline[
            baseline_metric
        ]

        validate_rule(
            "GOLD",
            table_name,
            f"RECONCILIATION_{gold_column.upper()}",
            expected_value,
            actual_value
        )


print("GOLD FINANCIAL RECONCILIATION ENGINE READY")

# Original DQ cell 21
standard_metric_mapping = {

    "TotalTransactions": "TotalTransactions",

    "TotalQuantity": "TotalQuantity",

    "TotalSpendPence": "TotalSpendPence",

    "CompliantSpendPence": "CompliantSpendPence",

    "UnlinkedSpendPence": "UnlinkedSpendPence"
}

delivery_metric_mapping = {

    **standard_metric_mapping,

    "OnTimeTransactions": "OnTimeTransactions",

    "LateTransactions": "LateTransactions"
}

gold_reconciliation_registry = {

    "category_performance":
        standard_metric_mapping,

    "customer_performance":
        delivery_metric_mapping,

    "site_performance":
        delivery_metric_mapping,

    "regional_performance":
        delivery_metric_mapping
}

for table_name, metric_mapping in (
    gold_reconciliation_registry.items()
):

    validate_gold_metrics(
        table_name,
        metric_mapping
    )

print("\n===== DATA QUALITY SUMMARY =====")

print("Total DQ rules:", len(dq_results))

print("Passed rules:", sum(
    r["ValidationStatus"] == "PASS"
    for r in dq_results
))

print("Failed rules:", sum(
    r["ValidationStatus"] == "FAIL"
    for r in dq_results
))

print("GOLD STANDARD METRICS VALIDATION COMPLETED")

# Original DQ cell 22
compliant_sales = silver_sales.filter(
    F.col("ContractComplianceStatus") == "COMPLIANT"
)

contract_baseline = compliant_sales.agg(

    F.count("*").alias("ContractTransactions"),

    F.sum("Quantity").alias("ContractQuantity"),

    F.sum("NetTotalPence").alias("ContractSpendPence"),

    F.sum(
        F.when(
            F.col("PricingCoverageStatus")
            == "HISTORICAL_PRICE_AVAILABLE",
            1
        ).otherwise(0)
    ).alias("ContractHistoricalAvailable"),

    F.sum(
        F.when(
            F.col("PricingCoverageStatus")
            == "NO_APPLICABLE_HISTORY",
            1
        ).otherwise(0)
    ).alias("ContractNoHistory"),

    F.sum(
        F.when(F.col("OnTime") == 1, 1).otherwise(0)
    ).alias("ContractOnTime"),

    F.sum(
        F.when(F.col("OnTime") == 0, 1).otherwise(0)
    ).alias("ContractLate")

).first().asDict()

silver_baseline.update(contract_baseline)

contract_metric_mapping = {

    "TotalTransactions": "ContractTransactions",

    "TotalQuantity": "ContractQuantity",

    "TotalSpendPence": "ContractSpendPence",

    "HistoricalPriceAvailable":
        "ContractHistoricalAvailable",

    "NoApplicableHistory": "ContractNoHistory",

    "OnTimeTransactions": "ContractOnTime",

    "LateTransactions": "ContractLate"
}

validate_gold_metrics(
    "contract_performance",
    contract_metric_mapping
)

print("GOLD CONTRACT RECONCILIATION COMPLETED")

# Original DQ cell 23
gold_opportunities = spark.table(
    f"{GOLD}.procurement_opportunities"
)

# 1. Transaction count

validate_rule(
    "GOLD",
    "procurement_opportunities",
    "TRANSACTION_COUNT",
    silver_baseline["TotalTransactions"],
    gold_opportunities.count()
)

# 2. Primary key integrity

validate_primary_key(
    "GOLD",
    "procurement_opportunities",
    ["SalesTransactionID"]
)

# 3. Financial reconciliation

opportunity_metric_mapping = {

    "Quantity": "TotalQuantity",

    "NetTotalPence": "TotalSpendPence",

    "ContractPPVGBP": "ContractPPVGBP",

    "HistoricalPPVGBP": "HistoricalPPVGBP",

    "PotentialPriceOpportunityGBP":
        "PotentialOpportunityGBP"
}

validate_gold_metrics(
    "procurement_opportunities",
    opportunity_metric_mapping
)

# 4. Opportunity flag reconciliation

expected_unfavourable = silver_sales.filter(
    F.col("PriceOpportunityStatus") == "UNFAVOURABLE"
).count()

actual_unfavourable = gold_opportunities.agg(
    F.sum("OpportunityFlag")
).first()[0]

validate_rule(
    "GOLD",
    "procurement_opportunities",
    "OPPORTUNITY_FLAG_RECONCILIATION",
    expected_unfavourable,
    actual_unfavourable
)

# 5. Comparable transaction reconciliation

expected_comparable = silver_sales.filter(
    F.col("PriceOpportunityStatus") != "NOT_COMPARABLE"
).count()

actual_comparable = gold_opportunities.agg(
    F.sum("ComparableFlag")
).first()[0]

validate_rule(
    "GOLD",
    "procurement_opportunities",
    "COMPARABLE_FLAG_RECONCILIATION",
    expected_comparable,
    actual_comparable
)

# 6. Data quality summary

print("\n===== DATA QUALITY SUMMARY =====")

print("Total DQ rules:", len(dq_results))

print("Passed rules:", sum(
    r["ValidationStatus"] == "PASS"
    for r in dq_results
))

print("Failed rules:", sum(
    r["ValidationStatus"] == "FAIL"
    for r in dq_results
))

print("ADVANCED GOLD RECONCILIATION COMPLETED")

# Original DQ cell 24
remaining_gold_tables = [

    "executive_kpis",

    "monthly_spend",

    "supplier_intelligence"
]

for table_name in remaining_gold_tables:

    df = spark.table(
        f"{GOLD}.{table_name}"
    )

    print("\n" + "=" * 60)

    print("TABLE:", table_name)

    print("ROWS:", df.count())

    print("COLUMNS:", df.columns)

    print("DATA TYPES:", df.dtypes)

    display(df.limit(3))

print("REMAINING GOLD SCHEMA INSPECTION COMPLETED")

# Original DQ cell 25
executive_baseline = silver_sales.agg(

    F.countDistinct("SupplierID").alias(
        "TotalSuppliers"
    ),

    F.countDistinct("ProductID").alias(
        "TotalProducts"
    ),

    F.countDistinct("CustomerID").alias(
        "TotalCustomers"
    ),

    F.countDistinct("SiteID").alias(
        "TotalSites"
    ),

    F.countDistinct("SalesTransactionID").alias(
        "UniqueTransactions"
    )

).first().asDict()

silver_baseline.update(executive_baseline)

print("===== EXTENDED EXECUTIVE BASELINE =====")

for metric, value in executive_baseline.items():

    print(f"{metric}: {value}")

print("EXTENDED EXECUTIVE BASELINE READY")

# Original DQ cell 26
for table_name in [
    "executive_kpis",
    "monthly_spend",
    "supplier_intelligence"
]:

    df = spark.table(
        f"{GOLD}.{table_name}"
    )

    print(f"\n{table_name}:")
    print(", ".join(df.columns))

print("\nFINAL GOLD SCHEMA READY")

# Original DQ cell 27
remaining_tables = [
    "executive_kpis",
    "monthly_spend",
    "supplier_intelligence"
]

remaining_metric_registry = {}

for table_name in remaining_tables:

    columns = gold_schema_registry[table_name]

    matched_metrics = {
        column: column
        for column in columns
        if column in silver_baseline
    }

    remaining_metric_registry[table_name] = (
        matched_metrics
    )

    print(f"\nTABLE: {table_name}")

    print("Matched metrics:", matched_metrics)

    print("Available columns:", columns)

print("\nDYNAMIC METRIC MAPPING READY")

# Original DQ cell 28
additive_metrics = {

    "TotalTransactions",
    "TotalQuantity",
    "TotalSpendPence",
    "CompliantSpendPence",
    "UnlinkedSpendPence",
    "OnTimeTransactions",
    "LateTransactions"
}

executive_metrics = additive_metrics | {

    "TotalSuppliers",
    "TotalProducts",
    "TotalCustomers",
    "TotalSites",
    "UniqueTransactions"
}

for table_name, mapping in (
    remaining_metric_registry.items()
):

    allowed_metrics = (
        executive_metrics
        if table_name == "executive_kpis"
        else additive_metrics
    )

    safe_mapping = {
        column: metric
        for column, metric in mapping.items()
        if metric in allowed_metrics
    }

    if table_name == "executive_kpis":

        validate_rule(
            "GOLD",
            table_name,
            "EXECUTIVE_SINGLE_ROW_GRAIN",
            1,
            spark.table(f"{GOLD}.{table_name}").count()
        )

    if safe_mapping:

        validate_gold_metrics(
            table_name,
            safe_mapping
        )

    print("\nValidated metrics:", list(safe_mapping))

    print(
        "Unmapped expected metrics:",
        sorted(allowed_metrics - set(safe_mapping))
    )

print("\n===== DATA QUALITY SUMMARY =====")

print("Total DQ rules:", len(dq_results))

print("Passed rules:", sum(
    r["ValidationStatus"] == "PASS"
    for r in dq_results
))

print("Failed rules:", sum(
    r["ValidationStatus"] == "FAIL"
    for r in dq_results
))

print("DYNAMIC GOLD RECONCILIATION COMPLETED")

# Original DQ cell 29
bronze_freshness_results = []

for table_name in sorted(bronze_tables):

    df = spark.table(
        f"{BRONZE}.{table_name}"
    )

    if "_ingested_at" not in df.columns:

        validate_rule(
            "BRONZE",
            table_name,
            "INGESTION_TIMESTAMP_EXISTS",
            True,
            False
        )

        continue

    metrics = df.agg(

        F.min("_ingested_at").alias(
            "FirstIngestion"
        ),

        F.max("_ingested_at").alias(
            "LastIngestion"
        ),

        F.count(
            F.when(
                F.col("_ingested_at").isNull(), 1
            )
        ).alias("NullTimestamps"),

        F.count(
            F.when(
                F.col("_ingested_at")
                > F.current_timestamp(), 1
            )
        ).alias("FutureTimestamps")

    ).first().asDict()

    validate_rule(
        "BRONZE",
        table_name,
        "NULL_INGESTION_TIMESTAMPS",
        0,
        metrics["NullTimestamps"]
    )

    validate_rule(
        "BRONZE",
        table_name,
        "FUTURE_INGESTION_TIMESTAMPS",
        0,
        metrics["FutureTimestamps"]
    )

    bronze_freshness_results.append({

        "TableName": table_name,

        **metrics
    })

display(
    spark.createDataFrame(
        bronze_freshness_results
    )
)

print("BRONZE TIMESTAMP VALIDATION COMPLETED")

# Original DQ cell 30
silver_timestamp_metrics = silver_sales.agg(

    F.count(
        F.when(
            F.col("_silver_processed_at").isNull(),
            1
        )
    ).alias("NullProcessingTimestamps"),

    F.count(
        F.when(
            F.col("_silver_processed_at")
            > F.current_timestamp(),
            1
        )
    ).alias("FutureProcessingTimestamps"),

    F.count(
        F.when(
            F.col("_silver_processed_at")
            < F.col("_ingested_at"),
            1
        )
    ).alias("InvalidProcessingSequence"),

    F.min("_silver_processed_at").alias(
        "FirstProcessing"
    ),

    F.max("_silver_processed_at").alias(
        "LastProcessing"
    )

).first().asDict()

for metric in [

    "NullProcessingTimestamps",

    "FutureProcessingTimestamps",

    "InvalidProcessingSequence"
]:

    validate_rule(
        "SILVER",
        "sales_enriched",
        metric.upper(),
        0,
        silver_timestamp_metrics[metric]
    )

print("\n===== SILVER PROCESSING TIMESTAMPS =====")

for metric, value in silver_timestamp_metrics.items():

    print(f"{metric}: {value}")

print("\n===== DATA QUALITY SUMMARY =====")

print("Total DQ rules:", len(dq_results))

print("Passed rules:", sum(
    r["ValidationStatus"] == "PASS"
    for r in dq_results
))

print("Failed rules:", sum(
    r["ValidationStatus"] == "FAIL"
    for r in dq_results
))

print("SILVER TIMESTAMP VALIDATION COMPLETED")

# Original DQ cell 31
gold_history_results = []

for table_name in sorted(expected_gold_tables):

    full_table_name = f"{GOLD}.{table_name}"

    history_df = spark.sql(
        f"DESCRIBE HISTORY {full_table_name}"
    )

    latest_commit = history_df.orderBy(
        F.col("version").desc()
    ).limit(1)

    latest_commit = latest_commit.select(

        F.lit(table_name).alias("TableName"),

        F.col("version").alias("DeltaVersion"),

        F.col("timestamp").alias("LastCommit"),

        F.col("operation").alias("LastOperation"),

        F.round(
            (
                F.unix_timestamp(
                    F.current_timestamp()
                )
                - F.unix_timestamp("timestamp")
            ) / 3600,
            2
        ).alias("CommitAgeHours")

    ).first()

    if latest_commit is not None:

        gold_history_results.append(
            latest_commit.asDict()
        )

gold_history_df = spark.createDataFrame(
    gold_history_results
)

display(
    gold_history_df.orderBy("TableName")
)

print("Gold tables inspected:",
      len(gold_history_results))

print("GOLD DELTA HISTORY INSPECTION COMPLETED")

# Original DQ cell 32
gold_history_registry = {

    row["TableName"]: row

    for row in gold_history_results
}

for table_name in sorted(expected_gold_tables):

    history = gold_history_registry.get(
        table_name
    )

    validate_rule(
        "GOLD",
        table_name,
        "DELTA_HISTORY_EXISTS",
        True,
        history is not None
    )

    if history is None:
        continue

    validate_rule(
        "GOLD",
        table_name,
        "VALID_DELTA_VERSION",
        True,
        history["DeltaVersion"] >= 0
    )

    validate_rule(
        "GOLD",
        table_name,
        "VALID_COMMIT_TIMESTAMP",
        True,
        history["LastCommit"] is not None
    )

    validate_rule(
        "GOLD",
        table_name,
        "NON_FUTURE_COMMIT",
        True,
        (
            history["CommitAgeHours"] is not None
            and history["CommitAgeHours"] >= 0
        )
    )

print("\n===== DATA QUALITY SUMMARY =====")

print("Total DQ rules:", len(dq_results))

print("Passed rules:", sum(
    r["ValidationStatus"] == "PASS"
    for r in dq_results
))

print("Failed rules:", sum(
    r["ValidationStatus"] == "FAIL"
    for r in dq_results
))

print("GOLD DELTA HISTORY VALIDATION COMPLETED")
 
validate_rule("MONITORING","LEGACY_RULES","LEGACY_RULE_COVERAGE",260,len(dq_results))
# Additional V2 invariants: raw content, run lineage, exact inventory and baseline parity.
validate_rule("MONITORING","SCHEMA_INVENTORY","EXACT_PREREQUISITE_NAMES",True,
    table_set(MONITORING)-{"data_quality_log","release_manifest"}==
    {"run_context","bronze_ingestion_log","silver_transformation_log","gold_analytics_log"})
snapshot_files = inventory(ctx.SnapshotPath)
for table in TABLES:
    raw = spark.read.parquet(snapshot_files[table+".parquet"].path)
    target = spark.table(f"{BRONZE}.{table.lower()}")
    same = raw.dtypes == target.select(*raw.columns).dtypes and (
        raw.exceptAll(target.select(*raw.columns)).limit(1).count()==0 and
        target.select(*raw.columns).exceptAll(raw).limit(1).count()==0)
    validate_rule("BRONZE",table.lower(),"FULL_SOURCE_CONTENT_MATCH",True,same)
    validate_rule("BRONZE",table.lower(),"RUN_ID_LINEAGE",0,
        target.filter(F.col("_run_id").isNull() | (F.col("_run_id")!=RUN_ID)).count())
validate_rule("SILVER","sales_enriched","RUN_ID_LINEAGE",0,
    silver_sales.filter(F.col("_run_id").isNull() | (F.col("_run_id")!=RUN_ID)).count())
if ctx.SnapshotMode=="baseline":
    # Read only, compare V2 to the known working V1. Never modify V1.
    for layer, tables in [("silver",["sales_enriched"]),("gold",sorted(expected_gold_tables))]:
        for table in tables:
            candidate=spark.table(f"{SCHEMAS[layer]}.{table}")
            original=spark.table(f"{CATALOG}.{layer}.{table}")
            ignore={"_ingested_at","_source_file","_run_id","_silver_processed_at"} if layer=="silver" else set()
            columns=[c for c in candidate.columns if c not in ignore]
            same=candidate.dtypes==original.dtypes and candidate.select(*columns).exceptAll(
                original.select(*columns)).limit(1).count()==0 and original.select(*columns).exceptAll(
                candidate.select(*columns)).limit(1).count()==0
            validate_rule(layer,table,"V1_BASELINE_PARITY",True,same)

# Persist audit before the quality gate (failed rules are retained).
require(len(dq_results)>=260,"Incomplete DQ rule execution")
keys=[(r["RunID"],r["Layer"],r["TableName"],r["RuleName"]) for r in dq_results]
require(len(set(keys))==len(keys),"Duplicate DQ rule keys")
schema = T.StructType([
    T.StructField(name,T.StringType(),False) for name in
    ["RunID","Layer","TableName","RuleName","ExpectedValue","ActualValue","Severity","ValidationStatus"]
]+[T.StructField("ValidationTimestamp",T.TimestampType(),False)])
audit_df=spark.createDataFrame(dq_results,schema)
persisted=persist(audit_df,f"{MONITORING}.data_quality_log",ignore=("ValidationTimestamp",))
failed=persisted.filter(F.col("ValidationStatus")!="PASS").count()
print("V2 DQ RESULTS",persisted.count(),"rules;",failed,"failures")
require(failed==0,"V2 QUALITY GATE FAILED; candidate not released. Use a NEW run_id after remediation.")
# Release manifest pins every candidate data-table version. NOT a production pointer.
release=[]
for layer,tables in [("bronze",sorted(t.lower() for t in TABLES)),
                     ("silver",["sales_enriched"]),("gold",sorted(expected_gold_tables))]:
    for table in tables:
        name=f"{SCHEMAS[layer]}.{table}"
        info=spark.sql(f"DESCRIBE HISTORY {name}").orderBy(F.desc("version")).first()
        release.append((RUN_ID,layer,table,name,int(info["version"]),spark.table(name).count(),"VALIDATED_CANDIDATE"))
manifest_df=spark.createDataFrame(release,"RunID string, Layer string, TableName string, FullTableName string, DeltaVersion long, RowCount long, Status string")
require(len(release)==33,"Invalid candidate release inventory")
persist(manifest_df,f"{MONITORING}.release_manifest")
print("V2 QUALITY GATE PASSED | VALIDATED CANDIDATE | 33 DATA TABLES | NO V1 UPDATE")


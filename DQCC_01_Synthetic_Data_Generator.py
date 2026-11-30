# Databricks notebook source
# MAGIC %md
# MAGIC # DQCC – Synthetic Monitoring Data Generator
# MAGIC
# MAGIC **Purpose:** Create exactly three Unity Catalog tables with controlled data-quality issues for the DQCC Databricks App.
# MAGIC
# MAGIC **Persisted outputs:**
# MAGIC - `dqcc_catalog.dqcc_demo.customers_source`
# MAGIC - `dqcc_catalog.dqcc_demo.products_source`
# MAGIC - `dqcc_catalog.dqcc_demo.sales_source`
# MAGIC
# MAGIC No clean baseline tables, scenario-manifest tables, volume-history tables, or cleaning pipelines are created.
# MAGIC
# MAGIC The notebook generates valid records in memory and injects known defects before writing the three monitoring targets. DQCC must independently discover and detect those issues.

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Environment setup

# COMMAND ----------
from pyspark.sql import functions as F
from pyspark.sql import types as T
from datetime import datetime, date, timedelta
from decimal import Decimal
import random
import uuid

# Set these values for your workspace.
CATALOG_NAME = "dqcc_catalog"
SCHEMA_NAME = "dqcc_demo"

# Reproducible data generation.
SEED = 42
random.seed(SEED)

# Expected base volumes.
CUSTOMER_COUNT = 1000
PRODUCT_COUNT = 100
SALES_COUNT = 5000

# The three and only three tables persisted by this notebook.
spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG_NAME}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG_NAME}.{SCHEMA_NAME}")
spark.sql(f"USE CATALOG {CATALOG_NAME}")
spark.sql(f"USE SCHEMA {SCHEMA_NAME}")

print(f"Target: {CATALOG_NAME}.{SCHEMA_NAME}")
print("Only customers_source, products_source and sales_source will be created.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Reference values and schemas
# MAGIC
# MAGIC These Python lists are only used while generating realistic records. They are not written as Unity Catalog tables.

# COMMAND ----------
FIRST_NAMES = [
    "Aarav", "Ananya", "Arjun", "Diya", "Ishaan", "Kavya", "Kiran",
    "Meera", "Nila", "Rohan", "Sanjay", "Sneha", "Varun", "Vikram"
]
LAST_NAMES = [
    "Sharma", "Iyer", "Rao", "Patel", "Reddy", "Nair", "Kumar",
    "Das", "Menon", "Gupta", "Joshi", "Pillai"
]
CITIES = ["Chennai", "Bengaluru", "Hyderabad", "Mumbai", "Pune", "Delhi", "Kochi"]
CUSTOMER_STATUSES = ["ACTIVE", "INACTIVE", "PENDING"]
PRODUCT_CATEGORIES = ["Electronics", "Home", "Grocery", "Fashion", "Sports"]
PRODUCT_STATUSES = ["ACTIVE", "INACTIVE", "DISCONTINUED"]
PAYMENT_METHODS = ["UPI", "CARD", "CASH", "NETBANKING"]
SALES_CHANNELS = ["ONLINE", "STORE", "MOBILE"]
SOURCE_SYSTEMS = ["ERP", "CRM", "POS"]

today = date.today()
now = datetime.now()

customer_schema = T.StructType([
    T.StructField("customer_id", T.StringType(), False),
    T.StructField("full_name", T.StringType(), True),
    T.StructField("email", T.StringType(), True),
    T.StructField("phone", T.StringType(), True),
    T.StructField("city", T.StringType(), True),
    T.StructField("registration_date", T.DateType(), True),
    T.StructField("customer_status", T.StringType(), True),
    T.StructField("source_system", T.StringType(), True),
    T.StructField("batch_id", T.StringType(), True),
    T.StructField("ingestion_timestamp", T.TimestampType(), True),
    T.StructField("updated_at", T.TimestampType(), True)
])

product_schema = T.StructType([
    T.StructField("product_id", T.StringType(), False),
    T.StructField("product_name", T.StringType(), True),
    T.StructField("category", T.StringType(), True),
    T.StructField("price", T.DecimalType(12, 2), True),
    T.StructField("stock_quantity", T.IntegerType(), True),
    T.StructField("product_status", T.StringType(), True),
    T.StructField("source_system", T.StringType(), True),
    T.StructField("batch_id", T.StringType(), True),
    T.StructField("ingestion_timestamp", T.TimestampType(), True),
    T.StructField("updated_at", T.TimestampType(), True)
])

sales_schema = T.StructType([
    T.StructField("transaction_id", T.StringType(), False),
    T.StructField("customer_id", T.StringType(), True),
    T.StructField("product_id", T.StringType(), True),
    T.StructField("quantity", T.IntegerType(), True),
    T.StructField("unit_price", T.DecimalType(12, 2), True),
    T.StructField("total_amount", T.DecimalType(14, 2), True),
    T.StructField("transaction_date", T.DateType(), True),
    T.StructField("payment_method", T.StringType(), True),
    T.StructField("sales_channel", T.StringType(), True),
    T.StructField("source_system", T.StringType(), True),
    T.StructField("batch_id", T.StringType(), True),
    T.StructField("ingestion_timestamp", T.TimestampType(), True),
    T.StructField("updated_at", T.TimestampType(), True)
])

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Generate customer records and inject quality issues
# MAGIC
# MAGIC Controlled issues include missing values, invalid email formats, duplicate customer IDs and stale record-update timestamps.

# COMMAND ----------
customer_rows = []

for i in range(1, CUSTOMER_COUNT + 1):
    first = random.choice(FIRST_NAMES)
    last = random.choice(LAST_NAMES)
    registration = today - timedelta(days=random.randint(1, 1500))
    updated = now - timedelta(days=random.randint(0, 60))
    email = f"{first.lower()}.{last.lower()}{i}@example.com"

    customer_rows.append((
        f"C{i:05d}",
        f"{first} {last}",
        email,
        f"9{random.randint(100000000, 999999999)}",
        random.choice(CITIES),
        registration,
        random.choice(CUSTOMER_STATUSES),
        random.choice(SOURCE_SYSTEMS),
        f"BATCH-{random.randint(1, 12):03d}",
        now,
        updated
    ))

# Inject missing values.
for idx in [10, 45, 120, 250, 410, 650, 810, 920]:
    row = list(customer_rows[idx])
    row[2] = None if idx in [10, 120, 410, 810] else row[2]
    row[3] = None if idx in [45, 250, 650, 920] else row[3]
    customer_rows[idx] = tuple(row)

# Inject invalid email formats.
for idx, bad_email in [(20, "not-an-email"), (75, "missing-domain@"),
                       (300, "wrong-format.example.com"), (700, "user@invalid")]:
    row = list(customer_rows[idx])
    row[2] = bad_email
    customer_rows[idx] = tuple(row)

# Inject stale updated_at values.
for idx in [30, 130, 230, 330, 430, 530, 630, 730, 830, 930]:
    row = list(customer_rows[idx])
    row[10] = now - timedelta(days=90)
    customer_rows[idx] = tuple(row)

# Add duplicate customer records (same business key).
customer_rows.extend([customer_rows[100], customer_rows[500]])

customers_df = spark.createDataFrame(customer_rows, schema=customer_schema)

print("Customer records generated:", customers_df.count())
display(customers_df.limit(10))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Generate product records and inject quality issues
# MAGIC
# MAGIC Controlled issues include missing product attributes, invalid negative values and duplicate product IDs.

# COMMAND ----------
product_rows = []

for i in range(1, PRODUCT_COUNT + 1):
    product_rows.append((
        f"P{i:04d}",
        f"{random.choice(['Premium', 'Standard', 'Basic', 'Eco'])} {random.choice(['Phone', 'Chair', 'Rice', 'Shirt', 'Bottle', 'Headset', 'Lamp'])} {i}",
        random.choice(PRODUCT_CATEGORIES),
        Decimal(str(round(random.uniform(50, 50000), 2))),
        random.randint(0, 500),
        random.choice(PRODUCT_STATUSES),
        random.choice(SOURCE_SYSTEMS),
        f"BATCH-{random.randint(1, 12):03d}",
        now,
        now - timedelta(days=random.randint(0, 45))
    ))

# Missing values.
for idx in [5, 25, 65]:
    row = list(product_rows[idx])
    row[1] = None if idx == 5 else row[1]
    row[2] = None if idx == 25 else row[2]
    row[4] = None if idx == 65 else row[4]
    product_rows[idx] = tuple(row)

# Invalid numeric values.
for idx in [12, 48]:
    row = list(product_rows[idx])
    row[3] = Decimal("-99.00") if idx == 12 else Decimal("0.00")
    product_rows[idx] = tuple(row)

for idx in [18, 72]:
    row = list(product_rows[idx])
    row[4] = -5
    product_rows[idx] = tuple(row)

# Duplicate product records (same business key).
product_rows.extend([product_rows[9], product_rows[59], product_rows[79]])

products_df = spark.createDataFrame(product_rows, schema=product_schema)

print("Product records generated:", products_df.count())
display(products_df.limit(10))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Generate sales records and inject quality issues
# MAGIC
# MAGIC Controlled issues include nulls, duplicate transaction IDs, invalid quantities, unknown customer/product references and total-amount mismatches.

# COMMAND ----------
customer_ids = [f"C{i:05d}" for i in range(1, CUSTOMER_COUNT + 1)]
product_lookup = {
    row[0]: row[3]
    for row in product_rows[:PRODUCT_COUNT]
}

sales_rows = []

for i in range(1, SALES_COUNT + 1):
    customer_id = random.choice(customer_ids)
    product_id = f"P{random.randint(1, PRODUCT_COUNT):04d}"
    quantity = random.randint(1, 8)
    unit_price = product_lookup[product_id]
    total_amount = (unit_price * Decimal(quantity)).quantize(Decimal("0.01"))

    sales_rows.append((
        f"T{i:06d}",
        customer_id,
        product_id,
        quantity,
        unit_price,
        total_amount,
        today - timedelta(days=random.randint(0, 364)),
        random.choice(PAYMENT_METHODS),
        random.choice(SALES_CHANNELS),
        random.choice(SOURCE_SYSTEMS),
        f"BATCH-{random.randint(1, 12):03d}",
        now,
        now - timedelta(days=random.randint(0, 30))
    ))

# Null values.
for idx in [15, 115, 615, 1115, 2115]:
    row = list(sales_rows[idx])
    row[1] = None if idx in [15, 615] else row[1]
    row[7] = None if idx in [115, 1115, 2115] else row[7]
    sales_rows[idx] = tuple(row)

# Invalid quantity values.
for idx in [25, 225, 1225, 2225]:
    row = list(sales_rows[idx])
    row[3] = -2
    sales_rows[idx] = tuple(row)

# Unknown foreign-key references.
for idx in [35, 335, 1335]:
    row = list(sales_rows[idx])
    row[1] = "C99999"
    sales_rows[idx] = tuple(row)

for idx in [45, 445, 1445]:
    row = list(sales_rows[idx])
    row[2] = "P9999"
    sales_rows[idx] = tuple(row)

# Incorrect total amounts.
for idx in [55, 555, 1555, 2555]:
    row = list(sales_rows[idx])
    row[5] = (row[5] + Decimal("25.00")).quantize(Decimal("0.01"))
    sales_rows[idx] = tuple(row)

# Duplicate transaction IDs.
sales_rows.extend([sales_rows[99], sales_rows[999], sales_rows[1999],
                   sales_rows[2999], sales_rows[3999]])

sales_df = spark.createDataFrame(sales_rows, schema=sales_schema)

print("Sales records generated:", sales_df.count())
display(sales_df.limit(10))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6. Validate the three monitoring targets before writing
# MAGIC
# MAGIC These checks are notebook-generation validation only. They are not DQCC results and are not persisted as additional tables.

# COMMAND ----------
generated_dfs = {
    "customers_source": customers_df,
    "products_source": products_df,
    "sales_source": sales_df
}

for table_name, df in generated_dfs.items():
    print(f"\n{table_name}")
    print("Rows:", df.count())
    print("Columns:", len(df.columns))
    df.printSchema()

# COMMAND ----------
# MAGIC %md
# MAGIC ## 7. Write exactly three tables to Unity Catalog
# MAGIC
# MAGIC The tables are monitoring targets. Existing target tables are overwritten so rerunning this notebook produces a repeatable test dataset.

# COMMAND ----------
target_tables = {
    "customers_source": customers_df,
    "products_source": products_df,
    "sales_source": sales_df
}

for table_name, df in target_tables.items():
    full_name = f"{CATALOG_NAME}.{SCHEMA_NAME}.{table_name}"
    (df.write
       .format("delta")
       .mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(full_name))
    print(f"Written: {full_name}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 8. Verify persisted tables
# MAGIC
# MAGIC Confirm that exactly the three intended tables are present in the target schema.

# COMMAND ----------
expected_tables = {"customers_source", "products_source", "sales_source"}

actual_tables = {
    row.tableName
    for row in spark.sql(f"SHOW TABLES IN {CATALOG_NAME}.{SCHEMA_NAME}").collect()
}

print("Expected DQCC tables:", sorted(expected_tables))
print("Tables currently in target schema:", sorted(actual_tables))

missing_tables = expected_tables - actual_tables
if missing_tables:
    raise Exception(f"Missing expected tables: {sorted(missing_tables)}")

for table_name in sorted(expected_tables):
    full_name = f"{CATALOG_NAME}.{SCHEMA_NAME}.{table_name}"
    df = spark.table(full_name)
    print(f"\n{full_name}: {df.count()} rows")
    display(df.limit(5))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 9. Final summary
# MAGIC
# MAGIC The notebook creates only three persistent Unity Catalog tables. DQCC will discover these tables and run its own configured quality checks. No cleaning, remediation, extra result tables or automatic fixes are performed here.

# COMMAND ----------
summary_rows = [
    ("customers_source", spark.table(f"{CATALOG_NAME}.{SCHEMA_NAME}.customers_source").count()),
    ("products_source", spark.table(f"{CATALOG_NAME}.{SCHEMA_NAME}.products_source").count()),
    ("sales_source", spark.table(f"{CATALOG_NAME}.{SCHEMA_NAME}.sales_source").count())
]

summary_schema = T.StructType([
    T.StructField("table_name", T.StringType(), False),
    T.StructField("row_count", T.LongType(), False)
])

summary_df = spark.createDataFrame(summary_rows, schema=summary_schema)
display(summary_df)

print("DQCC synthetic monitoring data generation completed.")
print(f"Unity Catalog location: {CATALOG_NAME}.{SCHEMA_NAME}")
print("Persistent output tables: customers_source, products_source, sales_source")

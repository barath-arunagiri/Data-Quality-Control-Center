# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DQCC - Table Inspector
# Purpose: Discover and inspect tables registered in Unity Catalog.
# Catalog: dqcc
# Schema: retail_raw
#
# This notebook develops and validates the backend logic that will later
# power the Table Inspector section of the DQCC Databricks App.
# It does not modify source tables.

# COMMAND ----------

# 1. Initialize environment

from pyspark.sql import functions as F

CATALOG = "dqcc"
SCHEMA = "retail_raw"

spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")

print("DQCC Table Inspector initialized")
print(f"Catalog: {CATALOG}")
print(f"Schema: {SCHEMA}")

# COMMAND ----------

# 2. Discover tables dynamically

tables_df = spark.sql(f"SHOW TABLES IN `{CATALOG}`.`{SCHEMA}`")

display(tables_df)

table_names = sorted(
    row["tableName"] for row in tables_df.select("tableName").collect()
)

if not table_names:
    raise RuntimeError(
        f"No tables were found in {CATALOG}.{SCHEMA}. "
        "Confirm that the tables have been created and are accessible."
    )

print(f"Discovered {len(table_names)} table(s): {table_names}")

# COMMAND ----------

# 3. Retrieve table metadata and schema

metadata_rows = []

for table_name in table_names:
    full_table_name = f"`{CATALOG}`.`{SCHEMA}`.`{table_name}`"
    print(f"\nTable: {CATALOG}.{SCHEMA}.{table_name}")

    describe_df = spark.sql(f"DESCRIBE TABLE {full_table_name}")
    display(describe_df)

    table_df = spark.table(f"{CATALOG}.{SCHEMA}.{table_name}")

    for field in table_df.schema.fields:
        metadata_rows.append(
            (
                table_name,
                field.name,
                field.dataType.simpleString(),
                field.nullable
            )
        )

schema_summary_df = spark.createDataFrame(
    metadata_rows,
    ["table_name", "column_name", "data_type", "nullable"]
)

display(schema_summary_df)

# COMMAND ----------

# 4. Preview records from a selected table

# Change this value to inspect another discovered table.
selected_table = "customers"

if selected_table not in table_names:
    raise ValueError(
        f"'{selected_table}' was not discovered. "
        f"Available tables: {table_names}"
    )

selected_df = spark.table(f"{CATALOG}.{SCHEMA}.{selected_table}")

print(f"Preview: {CATALOG}.{SCHEMA}.{selected_table}")
display(selected_df.limit(10))

# COMMAND ----------

# 5. Table overview: row counts and column counts

overview_rows = []

for table_name in table_names:
    table_df = spark.table(f"{CATALOG}.{SCHEMA}.{table_name}")

    overview_rows.append(
        (
            table_name,
            table_df.count(),
            len(table_df.columns)
        )
    )

overview_df = spark.createDataFrame(
    overview_rows,
    ["table_name", "row_count", "column_count"]
)

display(overview_df)

# COMMAND ----------

# 6. Basic column profiling: null counts

# This is an initial profile for inspection. It is not yet the configurable
# DQ rule execution engine and does not change any source data.

profile_rows = []

for table_name in table_names:
    table_df = spark.table(f"{CATALOG}.{SCHEMA}.{table_name}")

    if not table_df.columns:
        continue

    expressions = [
        F.count(F.when(F.col(column_name).isNull(), 1)).alias(column_name)
        for column_name in table_df.columns
    ]

    null_counts = table_df.agg(*expressions).first().asDict()

    for column_name in table_df.columns:
        null_count = int(null_counts[column_name] or 0)
        profile_rows.append(
            (
                table_name,
                column_name,
                null_count
            )
        )

profile_df = spark.createDataFrame(
    profile_rows,
    ["table_name", "column_name", "null_count"]
)

display(profile_df)

# COMMAND ----------

# 7. Final validation summary

print("DQCC Table Inspector validation completed.")
print(f"Catalog: {CATALOG}")
print(f"Schema: {SCHEMA}")
print(f"Tables discovered: {len(table_names)}")
print(f"Tables: {', '.join(table_names)}")
print("Source tables were inspected only; no source data was modified.")
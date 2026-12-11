# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # DQCC – Optimized Table Inspector (Task 2)
# MAGIC Read-only source inspection; one combined profiling aggregation per table.
# MAGIC Optional persistence uses a separate staging table until the app's table_settings contract is confirmed.

# COMMAND ----------

from pyspark.sql import functions as F, types as T
from datetime import datetime, timezone
import time

CATALOG = 'dqcc'
SOURCE_SCHEMA = 'retail_raw'
CONFIG_SCHEMA = 'dqcc_config'
dbutils.widgets.dropdown('persist_profile', 'false', ['false', 'true'])
PERSIST_PROFILE = dbutils.widgets.get('persist_profile') == 'true'
START = time.perf_counter()
profiled_at = datetime.now(timezone.utc)

def quote(name):
    return '`' + name.replace('`', '``') + '`'

def qualified(*parts):
    return '.'.join(quote(p) for p in parts)

# COMMAND ----------

# Discover tables without previewing source records.
namespace = qualified(CATALOG, SOURCE_SCHEMA)
table_names = sorted({r.tableName for r in spark.sql(f'SHOW TABLES IN {namespace}').collect() if not r.isTemporary})
if not table_names:
    raise RuntimeError(f'No tables discovered in {namespace}')
print(f'Discovered {len(table_names)} tables: {table_names}')

# COMMAND ----------

# Retrieve schema and calculate all column null counts and row count together.
metadata_rows, overview_rows, profile_rows, combined_rows = [], [], [], []
for table_name in table_names:
    df = spark.table(qualified(CATALOG, SOURCE_SCHEMA, table_name))
    fields = df.schema.fields
    expressions = [F.count(F.lit(1)).alias('_total_rows')]
    expressions += [F.count(F.when(F.col(quote(field.name)).isNull(), 1)).alias(f'_null_{i}') for i, field in enumerate(fields)]
    values = df.agg(*expressions).first()
    total = int(values['_total_rows'])
    overview_rows.append((table_name, total, len(fields)))
    for i, field in enumerate(fields):
        nulls = int(values[f'_null_{i}'])
        if not 0 <= nulls <= total:
            raise ValueError(f'Invalid null count: {table_name}.{field.name}')
        dtype = field.dataType.simpleString()
        metadata_rows.append((table_name, field.name, dtype, field.nullable))
        profile_rows.append((table_name, field.name, nulls))
        combined_rows.append((CATALOG, SOURCE_SCHEMA, table_name, field.name, dtype, field.nullable, total, nulls, 100.0 * nulls / total if total else None, profiled_at))
    print(f'{table_name}: {total} rows, {len(fields)} columns')

# COMMAND ----------

# Preserve the original notebook's three DataFrame interfaces.
schema_summary_df = spark.createDataFrame(metadata_rows, 'table_name string, column_name string, data_type string, nullable boolean')
overview_df = spark.createDataFrame(overview_rows, 'table_name string, row_count long, column_count int')
profile_df = spark.createDataFrame(profile_rows, 'table_name string, column_name string, null_count long')
profile_snapshot_df = spark.createDataFrame(combined_rows, 'catalog_name string, schema_name string, table_name string, column_name string, data_type string, nullable boolean, row_count long, null_count long, null_percent double, profiled_at timestamp')

# COMMAND ----------

# Validate the full snapshot before any write.
expected_columns = sum(r[2] for r in overview_rows)
assert len(combined_rows) == expected_columns, 'Incomplete column profiling'
assert len({(r[2], r[3]) for r in combined_rows}) == expected_columns, 'Duplicate column metadata'
assert len(overview_rows) == len(table_names), 'Incomplete table profiling'

# COMMAND ----------

# Optional persistence: isolated snapshot, never overwrite application settings.
# Enable persist_profile=true only after reviewing the proposed staging schema.
if PERSIST_PROFILE:
    target = qualified(CATALOG, CONFIG_SCHEMA, 'table_profile_snapshot')
    spark.sql(f'CREATE SCHEMA IF NOT EXISTS {qualified(CATALOG, CONFIG_SCHEMA)}')
    profile_snapshot_df.write.format('delta').mode('overwrite').saveAsTable(target)
    print(f'Profile snapshot saved to {target}')
else:
    print('Persistence disabled. Existing table_settings remains unchanged.')

# COMMAND ----------

print(f'DQCC Table Inspector completed: {len(table_names)} tables, {expected_columns} columns; elapsed {time.perf_counter()-START:.2f} seconds')
print('Source tables were inspected only; no source data was modified.')

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from dqcc.dqcc_config.table_settings;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE dqcc.dqcc_config.table_settings;
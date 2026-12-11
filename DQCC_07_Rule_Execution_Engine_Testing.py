# Databricks notebook source
# MAGIC %md
# MAGIC # DQCC_07 — Rule Execution Engine Testing
# MAGIC Tests the supplied pipeline source snapshot with isolated in-memory fixtures. No writes to production tables. Run after attaching serverless compute. Refresh the embedded source when the pipeline changes.

# COMMAND ----------

import math
from datetime import date
from pyspark.sql import functions as F
results = []
def test(name, expected, fn):
    try:
        actual = fn()
        ok = math.isclose(actual, expected, rel_tol=1e-8, abs_tol=1e-8) if isinstance(expected,(int,float)) and not isinstance(expected,bool) and isinstance(actual,(int,float)) else actual == expected
        results.append((name,str(expected),str(actual),'PASS' if ok else 'FAIL',''))
    except Exception as e:
        results.append((name,str(expected),'','ERROR',str(e)[:500]))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Actual engine source snapshot (pipeline decorators removed for notebook execution)

# COMMAND ----------

import json

import re

import uuid

from datetime import datetime, timezone

from pyspark.sql import functions as F

CATALOG = 'dqcc'

SCHEMA = 'retail_raw'

MONITORS_TABLE = f'{CATALOG}.dqcc_config.monitors'

WARNING_MULTIPLIER = 2.0

HIGHER_IS_BETTER = {'distinct_count'}

RESULT_SCHEMA = 'run_id STRING, run_date DATE, monitor_id STRING, table_name STRING, metric STRING, column_name STRING, threshold DOUBLE, observed_value DOUBLE, status STRING, weight INT, severity STRING, evidence STRING, error STRING, executed_at STRING'

def _ident(name):
    """Validate an identifier coming from config (injection guard)."""
    if not re.fullmatch('[A-Za-z_][A-Za-z0-9_]*', str(name or '')):
        raise ValueError(f'invalid identifier: {name!r}')
    return str(name)

def _target(monitor):
    return f"`{CATALOG}`.`{SCHEMA}`.`{_ident(monitor['table_name'])}`"

def _evaluate(monitor, observed):
    """pass / warning / fail against the configured threshold (catalogue FR-08)."""
    if monitor['metric'] == 'row_count':
        p = monitor.get('params') or {}
        lo, hi = (p.get('min_rows'), p.get('max_rows'))
        ok = (lo is None or observed >= float(lo)) and (hi is None or observed <= float(hi))
        return 'pass' if ok else 'fail'
    threshold = float(monitor['threshold'] or 0.0)
    if monitor['metric'] in HIGHER_IS_BETTER:
        if observed >= threshold:
            return 'pass'
        if observed >= threshold * 0.5:
            return 'warning'
        return 'fail'
    if observed <= threshold:
        return 'pass'
    if observed <= threshold * WARNING_MULTIPLIER:
        return 'warning'
    return 'fail'

def _run_metric(monitor):
    """Return (observed, evidence) for one monitor. Read-only, never raises here."""
    metric = monitor['metric']
    column = monitor.get('column_name')
    params = monitor.get('params') or {}
    df = spark.table(_target(monitor))
    if metric == 'null_percent':
        c = _ident(column)
        row = df.agg(F.count(F.when(F.col(c).isNull(), 1)).alias('nulls'), F.count(F.lit(1)).alias('total')).first()
        nulls, total = (int(row['nulls']), int(row['total']))
        pct = nulls / total * 100.0 if total else 0.0
        return (pct, {'null_count': nulls, 'total_rows': total})
    if metric in ('duplicate_count', 'uniqueness'):
        c = _ident(column)
        row = df.agg(F.count(F.lit(1)).alias('total'), F.count(c).alias('non_null'), F.countDistinct(c).alias('distinct')).first()
        total = int(row['total'])
        non_null = int(row['non_null'])
        distinct = int(row['distinct'])
        groups = distinct + (1 if non_null < total else 0)
        return (float(total - groups), {'total_rows': total, 'distinct_keys': groups})
    if metric == 'format_validity':
        c = _ident(column)
        invalid = df.where(F.col(c).isNotNull() & ~F.col(c).rlike(params['regex'])).count()
        return (float(invalid), {'regex': params['regex']})
    if metric == 'range_validity':
        value = F.col(_ident(column))
        out_of_range = F.lit(False)
        if params.get('min') is not None:
            out_of_range = out_of_range | (value < F.lit(float(params['min'])))
        if params.get('max') is not None:
            out_of_range = out_of_range | (value > F.lit(float(params['max'])))
        violations = df.where(value.isNotNull() & out_of_range).count()
        return (float(violations), {'min': params.get('min'), 'max': params.get('max')})
    if metric == 'domain_validity':
        allowed = params.get('allowed_values') or []
        if isinstance(allowed, str):
            allowed = [v.strip() for v in allowed.split(',') if v.strip()]
        c = _ident(column)
        violations = df.where(F.col(c).isNotNull() & ~F.col(c).isin(allowed)).count()
        return (float(violations), {'allowed_values': allowed})
    if metric == 'consistency':
        value_col = _ident(params['value_col'])
        expected = F.col(_ident(params['factor_cols'][0]))
        for factor in params['factor_cols'][1:]:
            expected = expected * F.col(_ident(factor))
        difference = F.abs(F.col(value_col) - expected)
        violations = df.where(F.col(value_col).isNotNull() & (difference > F.lit(float(params.get('tolerance', 0.0))))).count()
        return (float(violations), {'value_col': params['value_col'], 'factor_cols': params['factor_cols']})
    if metric == 'referential_integrity':
        c = _ident(column)
        ref = spark.table(f"`{CATALOG}`.`{SCHEMA}`.`{_ident(params['ref_table'])}`")
        rc = _ident(params['ref_column'])
        child = df.select(c).alias('child')
        parent = ref.select(rc).alias('parent')
        joined = child.join(parent, F.col('child.' + c) == F.col('parent.' + rc), 'left')
        orphans = joined.where(F.col('child.' + c).isNotNull() & F.col('parent.' + rc).isNull()).count()
        return (float(orphans), {'ref_table': params['ref_table'], 'ref_column': params['ref_column']})
    if metric == 'freshness':
        c = _ident(column)
        row = df.agg(F.datediff(F.current_date(), F.to_date(F.max(F.col(c)))).alias('age')).first()
        return (float(row['age'] or 0), {'max_age_days': float(monitor['threshold'] or 0.0)})
    if metric == 'schema_check':
        expected = params.get('expected') or []
        actual = {f.name: f.dataType.simpleString() for f in df.schema.fields}
        missing = [name for name, _ in expected if name not in actual]
        mistyped = [name for name, family in expected if name in actual and (not actual[name].lower().startswith(family))]
        return (float(len(missing) + len(mistyped)), {'missing': missing, 'mistyped': mistyped})
    if metric == 'row_count':
        total = df.count()
        return (float(total), {'min_rows': params.get('min_rows'), 'max_rows': params.get('max_rows')})
    if metric == 'null_count':
        c = _ident(column)
        row = df.agg(F.count(F.when(F.col(c).isNull(), 1)).alias('nulls'), F.count(F.lit(1)).alias('total')).first()
        nulls, total = (int(row['nulls']), int(row['total']))
        return (float(nulls), {'null_count': nulls, 'total_rows': total})
    if metric == 'blank_count':
        c = _ident(column)
        row = df.agg(F.count(F.when(F.col(c).isNotNull() & (F.trim(F.col(c).cast('string')) == ''), 1)).alias('blanks'), F.count(F.lit(1)).alias('total')).first()
        blanks, total = (int(row['blanks']), int(row['total']))
        return (float(blanks), {'blank_count': blanks, 'total_rows': total})
    if metric == 'duplicate_percent':
        c = _ident(column)
        row = df.agg(F.count(F.lit(1)).alias('total'), F.count(c).alias('non_null'), F.countDistinct(c).alias('distinct')).first()
        total = int(row['total'])
        non_null = int(row['non_null'])
        distinct = int(row['distinct'])
        groups = distinct + (1 if non_null < total else 0)
        dupes = total - groups
        pct = dupes / total * 100.0 if total else 0.0
        return (pct, {'duplicate_count': dupes, 'total_rows': total, 'duplicate_percent': round(pct, 4)})
    if metric == 'distinct_count':
        c = _ident(column)
        row = df.agg(F.countDistinct(c).alias('distinct'), F.count(F.lit(1)).alias('total')).first()
        distinct, total = (int(row['distinct']), int(row['total']))
        return (float(distinct), {'distinct_count': distinct, 'total_rows': total})
    if metric == 'negative_count':
        c = _ident(column)
        row = df.agg(F.count(F.when(F.col(c).isNotNull() & (F.col(c) < F.lit(0)), 1)).alias('negatives'), F.count(F.lit(1)).alias('total')).first()
        negatives, total = (int(row['negatives']), int(row['total']))
        return (float(negatives), {'negative_count': negatives, 'total_rows': total})
    if metric == 'last_updated_time':
        c = _ident(column)
        row = df.agg(F.max(F.col(c)).alias('last_value'), F.floor((F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp(F.max(F.col(c)))) / 3600).alias('hours')).first()
        last_value = row['last_value']
        if last_value is None:
            raise ValueError('no non-null values to measure recency')
        hours = float(row['hours'] or 0)
        return (hours, {'last_updated_at': str(last_value), 'age_hours': hours})
    if metric == 'freshness_delay':
        c = _ident(column)
        ing = _ident(params.get('ingestion_column') or 'ingestion_timestamp')
        lag_hours = F.floor((F.unix_timestamp(F.col(ing)) - F.unix_timestamp(F.col(c))) / 3600)
        row = df.agg(F.max(lag_hours).alias('max_lag'), F.round(F.avg(lag_hours), 2).alias('avg_lag')).first()
        max_lag = float(row['max_lag'] or 0)
        return (max_lag, {'ingestion_column': params.get('ingestion_column') or 'ingestion_timestamp', 'max_delay_hours': max_lag, 'avg_delay_hours': float(row['avg_lag'] or 0)})
    if metric == 'row_count_deviation':
        total = df.count()
        expected = params.get('expected_rows')
        if expected is None:
            raise ValueError('expected_rows parameter required')
        expected = float(expected)
        deviation = abs(total - expected) / expected * 100.0 if expected else 0.0
        return (deviation, {'row_count': total, 'expected_rows': int(expected), 'deviation_percent': round(deviation, 4)})
    raise ValueError(f'Unsupported metric: {metric}')

def _deployed_monitors():
    """Deployed monitors from the governed config table (FR-16 gate respected:
    only status='deployed' ever executes; pending monitors are never run)."""
    rows = spark.read.table(MONITORS_TABLE).where("status = 'deployed'").collect()
    monitors = []
    for r in rows:
        m = r.asDict()
        try:
            m['params'] = json.loads(m.get('params') or '{}')
        except ValueError:
            m['params'] = {}
        monitors.append(m)
    return monitors

def scheduled_monitor_results():
    """Execute all deployed monitors and emit this run's result rows."""
    monitors = _deployed_monitors()
    run_id = uuid.uuid4().hex[:12]
    now = datetime.now(timezone.utc)
    executed_at = now.strftime('%Y-%m-%d %H:%M:%S')
    run_date = now.date()
    rows = []
    for m in monitors:
        observed, evidence, error = (None, {}, '')
        try:
            observed, evidence = _run_metric(m)
            status = _evaluate(m, observed)
        except Exception as exc:
            status, error = ('execution_error', str(exc)[:300])
        rows.append((run_id, run_date, m['monitor_id'], m['table_name'], m['metric'], m.get('column_name') or '', float(m['threshold'] or 0.0), observed, status, int(m['weight'] or 0), m['severity'] or '', json.dumps(evidence), error, executed_at))
    return spark.createDataFrame(rows, RESULT_SCHEMA)

from pyspark.sql import functions as F

RESULTS = 'dqcc.dqcc_results.scheduled_monitor_results'

SUMMARY_COLS = ('run_date', 'run_id', 'scope', 'table_name', 'checks_total', 'checks_pass', 'checks_warning', 'checks_fail', 'checks_error', 'total_weight', 'earned_weight', 'score')

def _with_score(df):
    return df.withColumn('score', F.when(F.col('total_weight') > 0, F.round(F.col('earned_weight') / F.col('total_weight') * 100, 1)))

def scheduled_score_summary():
    r = spark.read.table(RESULTS)
    credit = F.when(F.col('status') == 'pass', F.lit(1.0)).when(F.col('status') == 'warning', F.lit(0.5)).when(F.col('status') == 'fail', F.lit(0.0))
    scored = r.select('run_date', 'run_id', 'table_name', 'status', 'weight', (credit * F.col('weight')).alias('earned'))
    scorable = F.col('status') != 'execution_error'
    per_table = scored.groupBy('run_date', 'run_id', 'table_name').agg(F.count(F.lit(1)).alias('checks_total'), F.sum(F.when(F.col('status') == 'pass', 1).otherwise(0)).alias('checks_pass'), F.sum(F.when(F.col('status') == 'warning', 1).otherwise(0)).alias('checks_warning'), F.sum(F.when(F.col('status') == 'fail', 1).otherwise(0)).alias('checks_fail'), F.sum(F.when(~scorable, 1).otherwise(0)).alias('checks_error'), F.sum(F.when(scorable, F.col('weight')).otherwise(F.lit(0))).alias('total_weight'), F.sum(F.col('earned')).alias('earned_weight'))
    overall = per_table.groupBy('run_date', 'run_id').agg(F.sum('checks_total').alias('checks_total'), F.sum('checks_pass').alias('checks_pass'), F.sum('checks_warning').alias('checks_warning'), F.sum('checks_fail').alias('checks_fail'), F.sum('checks_error').alias('checks_error'), F.sum('total_weight').alias('total_weight'), F.round(F.sum('earned_weight'), 1).alias('earned_weight')).withColumn('table_name', F.lit('(overall)'))
    tables = _with_score(per_table).withColumn('scope', F.lit('table'))
    totals = _with_score(overall).withColumn('scope', F.lit('overall'))
    return tables.select(*SUMMARY_COLS).unionByName(totals.select('run_date', 'run_id', 'scope', 'table_name', 'checks_total', 'checks_pass', 'checks_warning', 'checks_fail', 'checks_error', 'total_weight', 'earned_weight', 'score'))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Isolated fixtures and metric tests

# COMMAND ----------

real_spark = spark
fixture = spark.createDataFrame([(1,'a@b.com',10,2,20,'A'),(1,'bad',-1,2,5,'B'),(2,None,0,1,0,'X'),(None,'  ',5,1,5,'A'),(None,'',None,1,None,None)], 'id int, email string, price int, qty int, total int, category string').withColumn('ts', F.current_date()-F.expr('INTERVAL 2 DAYS')).withColumn('ingestion_timestamp',F.col('ts').cast('timestamp')+F.expr('INTERVAL 3 HOURS'))
parent = real_spark.createDataFrame([(1,)],'id int')
# Freeze timestamp fixture relative to current clock; 2 days age can be 48+ hours.
fixture = fixture.withColumn('recent',F.current_timestamp()-F.expr('INTERVAL 2 HOURS 10 MINUTES'))
class FixtureSpark:
    def __init__(self, tables): self.tables=tables
    def table(self,name): return self.tables[name.replace('`','').split('.')[-1]]
    @property
    def read(self): return self
    def createDataFrame(self,*a,**k): return real_spark.createDataFrame(*a,**k)

def m(metric,col=None,params=None,threshold=0):
    return dict(metric=metric,column_name=col,params=params or {},threshold=threshold,table_name='fixture')

cases=[('null_count','email',{},1),('null_percent','email',{},20),('blank_count','email',{},2),('duplicate_count','id',{},2),('uniqueness','id',{},2),('duplicate_percent','id',{},40),('distinct_count','id',{},2),('format_validity','email',{'regex':r'^[^@ ]+@[^@ ]+\.[^@ ]+$'},3),('negative_count','price',{},1),('range_validity','price',{'min':0,'max':5},2),('referential_integrity','id',{'ref_table':'parent','ref_column':'id'},1),('consistency',None,{'value_col':'total','factor_cols':['qty','price'],'tolerance':0.01},1),('last_updated_time','recent',{},2),('freshness_delay','ts',{},3),('row_count',None,{},5),('row_count_deviation',None,{'expected_rows':4},25),('schema_check',None,{'expected':[['id','int'],['missing','string'],['price','string']]},2),('domain_validity','category',{'allowed_values':['A','B']},1),('freshness','ts',{},2)]
try:
    spark=FixtureSpark({'fixture':fixture,'parent':parent})
    for metric,col,params,expected in cases:
        test('metric_'+metric,expected,lambda: _run_metric(m(metric,col,params))[0])
    def raises(fn):
        try: fn(); return False
        except Exception: return True
    test('unsupported_metric',True,lambda: raises(lambda:_run_metric(m('unknown'))))
    test('missing_column',True,lambda: raises(lambda:_run_metric(m('null_count','missing'))))
    test('invalid_identifier',True,lambda: raises(lambda:_run_metric(m('null_count','id;DROP'))))
    test('missing_baseline',True,lambda: raises(lambda:_run_metric(m('row_count_deviation'))))
    spark.tables['fixture']=fixture.limit(0)
    test('empty_null_percent',0,lambda:_run_metric(m('null_percent','email'))[0])
    test('empty_duplicate_percent',0,lambda:_run_metric(m('duplicate_percent','id'))[0])
finally:
    spark=real_spark

# COMMAND ----------

# MAGIC %md
# MAGIC ## Threshold boundaries

# COMMAND ----------

for value,status in [(0,'pass'),(4.99,'pass'),(5,'pass'),(5.01,'warning'),(10,'warning'),(10.01,'fail')]:
    test(f'lower_{value}',status,lambda:_evaluate(m('null_percent',threshold=5),value))
for value,status in [(0,'pass'),(0.01,'fail')]:
    test(f'zero_{value}',status,lambda:_evaluate(m('null_count'),value))
for value,status in [(4.99,'fail'),(5,'warning'),(9.99,'warning'),(10,'pass'),(11,'pass')]:
    test(f'higher_{value}',status,lambda:_evaluate(m('distinct_count',threshold=10),value))
for value,status in [(2,'fail'),(3,'pass'),(5,'pass'),(6,'fail')]:
    test(f'row_bounds_{value}',status,lambda:_evaluate(m('row_count',params={'min_rows':3,'max_rows':5}),value))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lifecycle, error capture and actual scoring function

# COMMAND ----------

config=real_spark.createDataFrame([('a','deployed','null_count','email',0.,20,'{}','fixture','high'),('b','pending','null_count','email',0.,10,'{}','fixture','high'),('c','removed','null_count','email',0.,10,'{}','fixture','high'),('d','cancelled','null_count','email',0.,10,'{}','fixture','high'),('e','deployed','null_count','missing',0.,10,'{}','fixture','high')], 'monitor_id string,status string,metric string,column_name string,threshold double,weight int,params string,table_name string,severity string')
try:
    spark=FixtureSpark({'monitors':config,'fixture':fixture})
    test('deployed_gate',['a','e'],lambda:sorted(x['monitor_id'] for x in _deployed_monitors()))
    run=scheduled_monitor_results()
    test('run_count',2,lambda:run.count())
    test('error_capture',1,lambda:run.where("status='execution_error' AND error <> ''").count())
    test('failed_check',1,lambda:run.where("status='fail'").count())
    sample=real_spark.createDataFrame([(date.today(),'test','customers','pass',20),(date.today(),'test','customers','warning',10),(date.today(),'test','products','fail',20),(date.today(),'test','products','execution_error',50)],'run_date date,run_id string,table_name string,status string,weight int')
    spark.tables['scheduled_monitor_results']=sample
    summary=scheduled_score_summary()
    for table,score in [('customers',83.3),('products',0.0),('(overall)',50.0)]:
        test('score_'+table,score,lambda:summary.where(F.col('table_name')==table).first()['score'])
    test('error_excluded_weight',50,lambda:summary.where("scope='overall'").first()['total_weight'])
    spark.tables['scheduled_monitor_results']=sample.where("status='execution_error'")
    test('all_errors_score',None,lambda:scheduled_score_summary().where("scope='overall'").first()['score'])
finally:
    spark=real_spark

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read-only workspace integration checks

# COMMAND ----------

for table,expected in [('customers',1002),('products',103),('sales',5005)]:
    test('source_count_'+table,expected,lambda:spark.table('dqcc.retail_raw.'+table).count())
for table in ['dqcc.dqcc_config.monitors','dqcc.dqcc_config.metric_functions','dqcc.dqcc_config.table_settings','dqcc.dqcc_results.scheduled_monitor_results','dqcc.dqcc_results.scheduled_score_summary']:
    test('exists_'+table,True,lambda:spark.catalog.tableExists(table))
def duplicate_daily():
    return spark.table(RESULTS).groupBy('run_date','monitor_id').count().where('count > 1').count()
test('persisted_daily_duplicates',0,duplicate_daily)
# Historical preservation and actual pipeline rerun require two externally triggered runs and before/after snapshots; not claimed by this notebook.

# COMMAND ----------

report=spark.createDataFrame(results,'test_id string, expected string, actual string, status string, error string')
display(report)
display(report.groupBy('status').count())
print(f'Executed {len(results)} tests; passed {sum(r[3]=="PASS" for r in results)}')
# Optional CI gate: uncomment after reviewing results.
# assert all(r[3]=='PASS' for r in results), 'DQCC tests failed'

# COMMAND ----------

assert all(r[3] == "PASS" for r in results), "DQCC tests failed"
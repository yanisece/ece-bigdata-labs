import os
from pyspark.sql import SparkSession, functions as F
bucket = os.environ['KUBERNETES_NAMESPACE']
spark = (SparkSession.builder.appName('lab08-iceberg').master('local[*]')
 .config('spark.hadoop.fs.s3a.endpoint', 'https://' + os.environ['AWS_S3_ENDPOINT'].removeprefix('https://'))
 .config('spark.hadoop.fs.s3a.access.key', os.environ['AWS_ACCESS_KEY_ID'])
 .config('spark.hadoop.fs.s3a.secret.key', os.environ['AWS_SECRET_ACCESS_KEY'])
 .config('spark.hadoop.fs.s3a.session.token', os.environ['AWS_SESSION_TOKEN'])
 .config('spark.hadoop.fs.s3a.aws.credentials.provider', 'org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider')
 .config('spark.hadoop.fs.s3a.path.style.access', 'true')
 .config('spark.sql.extensions', 'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
 .config('spark.sql.catalog.lab', 'org.apache.iceberg.spark.SparkCatalog')
 .config('spark.sql.catalog.lab.type', 'hadoop')
 .config('spark.sql.catalog.lab.warehouse', f's3a://{bucket}/warehouse').getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
try:
  for name, column in [('orders', 'source'), ('users', 'country')]:
      table = f'lab.silver.{name}'
      before = spark.table(table).count()
      snapshot = spark.sql(f'SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at DESC').first()[0]
      spark.sql(f'SELECT * FROM {table}.files').show(truncate=False)
      batch = spark.table(table).limit(3).withColumn('order_id' if name == 'orders' else 'user_id', F.expr('uuid()')).cache()
      batch.count()
      batch.writeTo(table).append()
      assert spark.table(table).count() == before + 3
      assert spark.sql(f'SELECT count(*) FROM {table} VERSION AS OF {snapshot}').first()[0] == before
      if column not in spark.table(table).columns:
         spark.sql(f'ALTER TABLE {table} ADD COLUMN {column} STRING')
      row = spark.table(table).limit(1).withColumn('order_id' if name == 'orders' else 'user_id', F.expr('uuid()')).withColumn(column, F.lit('spark' if name == 'orders' else 'FR')).cache()
      row.count()
      row.writeTo(table).append()
      assert spark.table(table).count() == before + 4
      spark.sql(f'SELECT snapshot_id, operation, committed_at FROM {table}.snapshots ORDER BY committed_at').show(truncate=False)
      spark.sql(f'DESCRIBE {table}').show(truncate=False)
      print('LAB08_VALIDATED', name, 'before', before, 'after', before + 4, 'snapshot_before', snapshot)
      batch.unpersist(); row.unpersist()
finally:
    spark.stop()

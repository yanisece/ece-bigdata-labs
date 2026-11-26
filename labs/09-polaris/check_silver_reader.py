from pathlib import Path
session=Path(__file__).with_name('session.py').read_text()
exec(session)
spark.sql('CREATE NAMESPACE IF NOT EXISTS polaris.gold')
spark.sql('CREATE TABLE IF NOT EXISTS polaris.gold.access_probe (id INT) USING iceberg')
spark.sql('SELECT * FROM polaris.gold.access_probe').collect()
print('DEV_GOLD_ACCESS_OK')
spark.stop()
exec(session.replace('"dev"','"silver"'))
n=spark.table('polaris.silver.orders').count()
assert n==2833
print('SILVER_READER_OK',n)
try:
    spark.table('polaris.gold.access_probe').collect()
except Exception as error:
    assert 'Forbidden' in str(error) or '403' in str(error),str(error)
    print('GOLD_ACCESS_DENIED_OK')
else:
    raise AssertionError('Gold unexpectedly readable')
spark.stop()

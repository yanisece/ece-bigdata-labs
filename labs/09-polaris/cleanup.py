from pathlib import Path
exec(Path(__file__).with_name('session.py').read_text())
spark.sql('DROP TABLE IF EXISTS polaris.gold.access_probe')
spark.sql('DROP NAMESPACE IF EXISTS polaris.gold')
spark.sql('DROP TABLE IF EXISTS polaris.silver.users')
assert spark.table('polaris.silver.orders').count()==2833
print('CLEANUP_OK_ORDERS_PRESERVED',2833)
spark.stop()

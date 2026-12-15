import pytest


@pytest.fixture(scope='session')
def spark():
    from pyspark.sql import SparkSession
    session = (SparkSession.builder.master('local[2]').appName('Project27_tests')
               .config('spark.driver.memory', '2g')
               .config('spark.sql.shuffle.partitions', '4')
               .config('spark.sql.session.timeZone', 'UTC')
               .config('spark.sql.ansi.enabled', 'false')
               .config('spark.ui.enabled', 'false').getOrCreate())
    session.sparkContext.setLogLevel('ERROR')
    yield session
    session.stop()

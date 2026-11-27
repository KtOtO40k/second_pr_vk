import os

from pyspark.sql import SparkSession


def build_spark(app_name: str) -> SparkSession:
    """SparkSession с Iceberg-каталогом `lake`: метаданные в PostgreSQL (JDBC), данные в MinIO (S3)."""
    e = os.environ
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
        .config("spark.sql.catalog.lake.uri", e["PG_URL"])
        .config("spark.sql.catalog.lake.jdbc.user", e["PG_USER"])
        .config("spark.sql.catalog.lake.jdbc.password", e["PG_PASSWORD"])
        .config("spark.sql.catalog.lake.jdbc.schema-version", "V1")
        .config("spark.sql.catalog.lake.warehouse", e["WAREHOUSE"])
        .config("spark.sql.catalog.lake.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.lake.s3.endpoint", e["S3_ENDPOINT"])
        .config("spark.sql.catalog.lake.s3.path-style-access", "true")
        .config("spark.sql.catalog.lake.client.region", e.get("AWS_REGION", "us-east-1"))
        .getOrCreate()
    )


def ensure_tables(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.iot")
    # Сырые события: неизменяемый "источник истины", ключ - event_id
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.iot.events (
            event_id        STRING,
            run_id          STRING,
            device_id       STRING,
            metric          STRING,
            value           DOUBLE,
            event_time      TIMESTAMP,
            ingest_time     TIMESTAMP,
            kafka_partition INT,
            kafka_offset    BIGINT
        ) USING iceberg
        PARTITIONED BY (days(event_time))
        """
    )
    # Живые агрегаты (окно 1 мин), считаются стримингом с watermark
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.iot.live_metrics (
            window_start TIMESTAMP,
            run_id       STRING,
            device_id    STRING,
            cnt          BIGINT,
            avg_value    DOUBLE,
            max_value    DOUBLE,
            event_ids    ARRAY<STRING>
        ) USING iceberg
        """
    )


    # Миграция старого стенда без удаления исторических данных.
    for table, column, dtype in [
        ("events", "run_id", "STRING"),
        ("live_metrics", "run_id", "STRING"),
        ("live_metrics", "event_ids", "ARRAY<STRING>"),
    ]:
        if column not in spark.table(f"lake.iot.{table}").columns:
            spark.sql(f"ALTER TABLE lake.iot.{table} ADD COLUMN {column} {dtype}")


def pg_connect(spark):
    e = os.environ
    # Драйвер загружен Spark в контекстный classloader.
    jvm = spark._jvm
    driver = jvm.java.lang.Thread.currentThread().getContextClassLoader().loadClass(
        "org.postgresql.Driver").newInstance()
    props = jvm.java.util.Properties()
    props.setProperty("user", e["PG_USER"])
    props.setProperty("password", e["PG_PASSWORD"])
    return driver.connect(e["PG_URL"], props)


def ensure_serving(spark):
    conn = pg_connect(spark)
    stmt = conn.createStatement()
    try:
        stmt.execute("""CREATE TABLE IF NOT EXISTS public.live_metrics (
            run_id TEXT NOT NULL,
            window_start TIMESTAMP NOT NULL,
            device_id TEXT NOT NULL,
            cnt BIGINT NOT NULL,
            avg_value DOUBLE PRECISION,
            max_value DOUBLE PRECISION,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (run_id, window_start, device_id)
        )""")
        stmt.execute("""DO $$ BEGIN
            IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='grafana_reader') THEN
                CREATE ROLE grafana_reader LOGIN PASSWORD 'grafana-reader';
            END IF;
        END $$""")
        stmt.execute("GRANT USAGE ON SCHEMA public TO grafana_reader")
        stmt.execute("GRANT SELECT ON public.live_metrics TO grafana_reader")
    finally:
        stmt.close()
        conn.close()


def publish_live(spark, rows):
    # Учебная витрина мала: один prepared batch на driver. Для больших объёмов нужен staging/COPY.
    conn = pg_connect(spark)
    conn.setAutoCommit(False)
    stmt = conn.prepareStatement("""INSERT INTO public.live_metrics
        (run_id, window_start, device_id, cnt, avg_value, max_value)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT (run_id, window_start, device_id) DO UPDATE SET
        cnt=EXCLUDED.cnt, avg_value=EXCLUDED.avg_value, max_value=EXCLUDED.max_value,
        updated_at=CURRENT_TIMESTAMP""")
    try:
        for r in rows:
            stmt.setString(1, r.run_id)
            stmt.setTimestamp(2, spark._jvm.java.sql.Timestamp.valueOf(str(r.window_start)))
            stmt.setString(3, r.device_id)
            stmt.setLong(4, r.cnt)
            stmt.setDouble(5, r.avg_value)
            stmt.setDouble(6, r.max_value)
            stmt.addBatch()
        stmt.executeBatch()
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        stmt.close()
        conn.close()

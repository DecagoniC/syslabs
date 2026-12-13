import argparse
import os

from pyspark.sql import SparkSession


def env(name, default):
    return os.environ.get(name, default)


def spark_session():
    return (
        SparkSession.builder.master("local[2]")
        .appName("events_hourly")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.type", "rest")
        .config("spark.sql.catalog.lake.uri", env("CATALOG_URI", "http://catalog:8181/catalog"))
        .config("spark.sql.catalog.lake.warehouse", env("CATALOG_WAREHOUSE", "lake"))
        .config("spark.sql.catalog.lake.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.lake.s3.endpoint", env("S3_ENDPOINT", "http://s3:9000"))
        .config("spark.sql.catalog.lake.s3.path-style-access", "true")
        .config("spark.sql.catalog.lake.s3.access-key-id", env("S3_ACCESS_KEY", "studentaccess"))
        .config("spark.sql.catalog.lake.s3.secret-access-key", env("S3_SECRET_KEY", "studentsecretkey"))
        .config("spark.sql.catalog.lake.client.region", env("S3_REGION", "stand"))
        .config("spark.sql.defaultCatalog", "lake")
        .getOrCreate()
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("day")
    args = parser.parse_args()
    day = args.day

    spark = spark_session()
    spark.sparkContext.setLogLevel("WARN")
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.clean.events_hourly (
            day DATE,
            hour TIMESTAMP,
            country STRING,
            events BIGINT,
            sensors BIGINT,
            sum_p1 DOUBLE
        )
        USING iceberg
        PARTITIONED BY (day)
        """
    )

    frame = spark.sql(
        f"""
        SELECT
            CAST(event_time AS DATE) AS day,
            date_trunc('HOUR', event_time) AS hour,
            COALESCE(country, '') AS country,
            COUNT(*) AS events,
            COUNT(DISTINCT sensor_id) AS sensors,
            SUM(CAST(`values`['P1'] AS DOUBLE)) AS sum_p1
        FROM lake.clean.events
        WHERE event_time >= to_timestamp('{day} 00:00:00')
          AND event_time <  to_timestamp('{day} 00:00:00') + INTERVAL 1 DAY
        GROUP BY CAST(event_time AS DATE), date_trunc('HOUR', event_time), COALESCE(country, '')
        """
    )

    frame.explain("formatted")
    frame.writeTo("lake.clean.events_hourly").overwritePartitions()
    count = spark.sql(
        f"SELECT COUNT(*) AS rows, COALESCE(SUM(events), 0) AS events "
        f"FROM lake.clean.events_hourly WHERE day = DATE '{day}'"
    ).first()
    print(f"day={day} rows={count['rows']} events={count['events']}")
    spark.stop()


if __name__ == "__main__":
    main()

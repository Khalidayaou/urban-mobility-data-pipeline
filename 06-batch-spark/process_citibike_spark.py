import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, TimestampType


def main():
    spark = (
        SparkSession.builder
        .appName("NYC_CitiBike_Batch_Processing")
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    base_lake = "/data-lake" if os.path.exists("/data-lake") else "data-lake"
    raw_path = os.path.join(base_lake, "raw", "citibike", "*.csv")
    processed_trips_path = os.path.join(base_lake, "processed", "citibike_parquet")
    processed_summary_path = os.path.join(base_lake, "processed", "station_summary_parquet")

    print(f"Lecture des fichiers CSV bruts depuis : {raw_path}")
    df_raw = spark.read.option("header", "true").option("inferSchema", "false").csv(raw_path)

    df_clean = (
        df_raw.select(
            F.col("ride_id"),
            F.col("rideable_type"),
            F.col("started_at").cast(TimestampType()).alias("started_at"),
            F.col("ended_at").cast(TimestampType()).alias("ended_at"),
            F.col("start_station_name"),
            F.col("start_station_id"),
            F.col("end_station_name"),
            F.col("end_station_id"),
            F.col("start_lat").cast(DoubleType()).alias("start_lat"),
            F.col("start_lng").cast(DoubleType()).alias("start_lng"),
            F.col("end_lat").cast(DoubleType()).alias("end_lat"),
            F.col("end_lng").cast(DoubleType()).alias("end_lng"),
            F.col("member_casual").alias("user_type"),
        )
        .filter(
            F.col("ride_id").isNotNull()
            & F.col("started_at").isNotNull()
            & F.col("ended_at").isNotNull()
        )
        .withColumn(
            "duration_minutes",
            F.round((F.unix_timestamp("ended_at") - F.unix_timestamp("started_at")) / 60.0, 2),
        )
        .withColumn("trip_date", F.to_date("started_at"))
        .withColumn("hour_of_day", F.hour("started_at"))
        .filter((F.col("duration_minutes") >= 1.0) & (F.col("duration_minutes") <= 1440.0))
    )

    total_clean = df_clean.count()
    print(f"Nombre total de trajets valides traités par Spark : {total_clean:,}")

    print(f"Écriture des données nettoyées en Parquet vers : {processed_trips_path}")
    (
        df_clean.write
        .mode("overwrite")
        .partitionBy("trip_date")
        .parquet(processed_trips_path)
    )

    df_station_summary = (
        df_clean.filter(F.col("start_station_name").isNotNull())
        .groupBy("start_station_id", "start_station_name", "user_type", "rideable_type")
        .agg(
            F.count("ride_id").alias("total_trips"),
            F.round(F.avg("duration_minutes"), 2).alias("avg_duration_min"),
            F.round(F.max("duration_minutes"), 2).alias("max_duration_min"),
        )
        .orderBy(F.desc("total_trips"))
    )

    print("Aperçu du Top 10 agrégé par Spark :")
    df_station_summary.show(10, truncate=False)

    df_station_summary.write.mode("overwrite").parquet(processed_summary_path)
    print("Traitement Batch Spark terminé avec succès !")

    spark.stop()


if __name__ == "__main__":
    main()
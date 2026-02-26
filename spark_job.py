import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

RAW_PATH = os.getenv("RAW_DATA_PATH", "/app/data/raw")
PROCESSED_PATH = os.getenv("PROCESSED_DATA_PATH", "/app/data/processed")


def create_spark_session():
    return (
        SparkSession.builder
        .appName("TaxiTripsTransformation")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def read_data(spark, path):
    return spark.read.parquet(path)


def clean_data(df):
    """Remove registros inválidos e nulos em campos críticos."""
    df = df.dropna(subset=["trip_distance", "fare_amount", "passenger_count"])
    df = df.filter(
        (F.col("trip_distance") > 0) &
        (F.col("fare_amount") > 0) &
        (F.col("passenger_count") > 0)
    )
    return df


def transform_data(df):
    """Calcula colunas derivadas e extrai features temporais."""
    df = df.withColumn(
        "trip_duration_min",
        F.round(
            (F.unix_timestamp("tpep_dropoff_datetime") -
             F.unix_timestamp("tpep_pickup_datetime")) / 60,
            2
        )
    )
    df = df.filter(
        (F.col("trip_duration_min") >= 1) &
        (F.col("trip_duration_min") <= 180)
    )
    df = df.withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
    df = df.withColumn("pickup_day_of_week", F.dayofweek("tpep_pickup_datetime"))
    df = df.withColumn("pickup_month", F.month("tpep_pickup_datetime"))
    df = df.withColumn(
        "avg_speed_mph",
        F.round(F.col("trip_distance") / (F.col("trip_duration_min") / 60), 2)
    )
    return df


def save_parquet(df, path):
    df.write.mode("overwrite").parquet(path)
    print(f"Dados salvos em: {path}")


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print(f"Lendo dados de: {RAW_PATH}")
    df = read_data(spark, RAW_PATH)
    print(f"Total de registros brutos: {df.count()}")

    print("Limpando dados...")
    df_clean = clean_data(df)

    print("Transformando dados...")
    df_transformed = transform_data(df_clean)
    total_processado = df_transformed.count()
    print(f"Registros após limpeza: {total_processado}")

    print("Salvando dados processados...")
    save_parquet(df_transformed, f"{PROCESSED_PATH}/trips")

    print("Calculando agregações por hora...")
    stats_by_hour = (
        df_transformed.groupBy("pickup_hour")
        .agg(
            F.count("*").alias("total_trips"),
            F.round(F.avg("trip_distance"), 2).alias("avg_distance_miles"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare_usd"),
            F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
            F.round(F.avg("avg_speed_mph"), 2).alias("avg_speed_mph"),
        )
        .orderBy("pickup_hour")
    )
    save_parquet(stats_by_hour, f"{PROCESSED_PATH}/stats_by_hour")

    print("Job finalizado com sucesso!")
    spark.stop()


if __name__ == "__main__":
    main()

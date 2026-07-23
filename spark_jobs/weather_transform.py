from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.functions import col, to_timestamp
from pathlib import Path
from pyspark.sql import SparkSession

jar_path = str(Path("jars/postgresql-42.7.7.jar").resolve())
jdbc_url = "jdbc:postgresql://localhost:5432/weather_pipeline"

properties = {
    "user": "akshaygn",
    "driver": "org.postgresql.Driver",
}
spark = (
    SparkSession.builder
    .appName("Weather Transformation")
    .config("spark.jars", jar_path)
    .getOrCreate()
)
print("Spark Started Successfully")
print(jar_path)
df = (
    spark.read
    .option("multiline", "true")
    .json("data/raw/*.json")
)

transformed_df = df.select(
    col("city"),
    col("latitude"),
    col("longitude"),
    to_timestamp(
    col("current.time"),
    "yyyy-MM-dd'T'HH:mm"
).alias("observation_time"),
    col("current.temperature_2m").alias("temperature"),
    col("current.relative_humidity_2m").alias("humidity"),
    col("current.wind_speed_10m").alias("wind_speed"),
    col("current.pressure_msl").alias("pressure")
)

transformed_df.printSchema()

output_path = "data/processed/weather_parquet"
print("Number of rows:", transformed_df.count())

transformed_df.show(truncate=False)
(
    transformed_df.write
    .mode("append")
    .jdbc(
        url=jdbc_url,
        table="weather_data",
        properties=properties,
    )
)
print("Parquet written successfully!")

parquet_df = spark.read.parquet(
    "data/processed/weather_parquet"
)

parquet_df.show()

spark.stop()
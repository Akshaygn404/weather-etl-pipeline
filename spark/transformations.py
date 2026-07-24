from pyspark.sql.functions import col, to_timestamp
from utils.logger import logger

def transform_weather(df):
    try:
        logger.info("Starting weather data transformation...")
        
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
        
        row_count = transformed_df.count()
        
        logger.info(f"Weather transformation completed successfully. Rows: {row_count}")
        return transformed_df

    except Exception as e:
                logger.exception(f"Failed to Transform data: {e}")
                raise  
        


from config.config_loader import load_config
from utils.logger import logger

from spark.session import create_spark_session
from spark.reader import read_weather_json
from spark.transformations import transform_weather
from spark.parquet_writer import write_parquet
from spark.postgres_loader import load_postgres
from utils.validation import validate_dataframe


def main():
    

    config = load_config()

    jdbc_url = (
        f"jdbc:postgresql://"
        f"{config['database']['host']}:"
        f"{config['database']['port']}/"
        f"{config['database']['database']}"
    )

    connection_properties = {
        "user": config["database"]["user"],
        "driver": "org.postgresql.Driver",
    }

    output_path = config["paths"]["processed_data"]

    spark = None

    try:

        
        logger.info("Starting Weather ETL Pipeline")
       

       
        spark = create_spark_session(config)

        
        df = read_weather_json(spark, config)

        
        transformed_df = transform_weather(df)

        validate_dataframe(transformed_df)

       
        write_parquet(
            transformed_df,
            output_path,
        )

      
        load_postgres(
            transformed_df,
            jdbc_url,
            config["database"]["table"],
            connection_properties,
        )

        logger.info("Weather ETL Pipeline completed successfully.")

    except Exception as e:

        logger.exception(f"Pipeline execution failed: {e}")

        raise

    finally:

        if spark is not None:
            spark.stop()
            logger.info("Spark Session stopped.")


if __name__ == "__main__":
    main()
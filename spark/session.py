from pyspark.sql import SparkSession
from utils.logger import logger
from pathlib import Path

def create_spark_session(config):
    
    try:
        logger.info("Creating Spark Session...")
        jar_path = str(Path(config["paths"]["jdbc_driver"]).resolve())
        spark=(
            SparkSession.builder
        .appName(config["spark"]["app_name"])
        .config("spark.jars", jar_path)
        .getOrCreate()
        )
        logger.info("Spark Session created successfully.")
        return spark
    except Exception as e:
        logger.exception(f"Failed to create Spark Session: {e}")
        raise

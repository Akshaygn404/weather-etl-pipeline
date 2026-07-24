from utils.logger import logger

def read_weather_json(spark,config):

    try:
        logger.info("Reading JSON Files")
        df = (
                spark.read
                .option("multiline", "true")
                .json(config["paths"]["raw_data"] + "/*.json")
            )
        logger.info("Successfully loaded raw weather data.")
        return df
    except Exception as e:
            logger.exception(f"Failed to read Json Files: {e}")
            raise 
    
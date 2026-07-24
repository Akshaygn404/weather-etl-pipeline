from utils.logger import logger
def write_parquet(transformed_df,output_path):

    try:

        
        logger.info("Writing Parquet dataset...")
        
        (
            transformed_df.write
            .mode("overwrite")
            .parquet(output_path)
        )

        logger.info("Parquet written successfully.")

    except Exception as e:
                logger.exception(f"Failed to write as parquet files: {e}")
                raise  
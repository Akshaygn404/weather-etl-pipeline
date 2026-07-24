from utils.logger import logger


def load_postgres(df, jdbc_url, table_name, connection_properties):
   
    try:

        logger.info(f"Loading data into PostgreSQL table '{table_name}'...")

        (
            df.write
            .mode("append")
            .jdbc(
                url=jdbc_url,
                table=table_name,
                properties=connection_properties,
            )
        )

        logger.info(
            f"Successfully loaded data into PostgreSQL table '{table_name}'."
        )

    except Exception as e:

        logger.exception(f"Failed to load data into PostgreSQL: {e}")

        raise
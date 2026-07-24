from utils.logger import logger


def validate_dataframe(df):
    

    try:

        logger.info("Validating transformed DataFrame...")

       

        row_count = df.count()

        if row_count == 0:
            raise ValueError("DataFrame is empty.")

        logger.info(f"Row Count Validation Passed ({row_count} rows)")

       

        required_columns = [
            "city",
            "latitude",
            "longitude",
            "observation_time",
            "temperature",
            "humidity",
            "wind_speed",
            "pressure",
        ]

        missing_columns = [
            column
            for column in required_columns
            if column not in df.columns
        ]

        if missing_columns:
            raise ValueError(
                f"Missing Columns: {missing_columns}"
            )

        logger.info("Column Validation Passed")

      

        for column in required_columns:

            null_count = (
                df.filter(df[column].isNull()).count()
            )

            if null_count > 0:

                raise ValueError(
                    f"{column} contains {null_count} null values."
                )

        logger.info("Null Validation Passed")

        logger.info("Data Validation Completed Successfully")

    except Exception as e:

        logger.exception(f"Data Validation Failed: {e}")

        raise
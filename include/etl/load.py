import pandas as pd
import logging

from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from snowflake.connector.pandas_tools import write_pandas

logger = logging.getLogger(__name__)


def load_data_to_snowflake(df: pd.DataFrame, database: str, schema: str, table: str) -> None:
    """
    Load data to Snowflake tables.
    Using write_pandas method for efficiency.
    Truncating tables before loading new data.
    If the table does not exist, it raises an error.
    This function assumes the Snowflake connection is set up in Airflow with the ID 'my_snowflake_conn'.
    The DataFrame's columns are converted to uppercase to match Snowflake's case sensitivity.   
    """
    if df.empty:
        raise ValueError("DataFrame is empty. No data to load into Snowflake.")
    df.columns = df.columns.str.upper()
    hook = SnowflakeHook(snowflake_conn_id = "my_snowflake_conn")
    with hook.get_conn() as conn:
        # Try to truncate existing table
        truncate_sql = f"TRUNCATE TABLE {database}.{schema}.{table}"
        try:
            conn.cursor().execute(truncate_sql)
            logger.info(f"Truncated table {database}.{schema}.{table}.")
        except Exception as e:
            # Check if error is due to table not existing
            error_msg = str(e).lower()
            if "does not exist" in error_msg or "object does not exist" in error_msg:
                raise ValueError(
                    f"Table {database}.{schema}.{table} does not exist. "
                    f"Please create the table in Snowflake first with the proper schema."
                )
            else:
                # Re-raise other unexpected errors
                raise e
        
        # Load new data into the truncated table
        success, nchunks, nrows, _ = write_pandas(
            conn = conn,
            df = df,
            table_name = table,
            database = database,
            schema = schema,
            overwrite = False,
            auto_create_table = False,
            use_logical_type = True # added mostly because of datetime columns which were not loading correctly in Snowflake
        )
        
        if not success:
            raise Exception(f"Failed to load data to Snowflake table {table}.")

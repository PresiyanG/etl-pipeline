import io
import pandas as pd
import logging 
import os

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.sdk.bases.operator import AirflowException

logger = logging.getLogger(__name__)

def extract_data_from_s3(bucket: str, folder: str, aws_conn_id: str, file_type: str = "csv", 
                         local_dir: str = "retail_etl_project/dags/data") -> dict:
    """
    Extracts data from S3 bucket and folder.
    Saves the files locally into  `local_dir` (default path is "retail_etl_project/dags/data"),
    Returns a dictionary mapping S3 keys to local file paths.
    The function supports both CSV and JSON file types.
    If the local directory does not exist, it creates it.
    The function assumes the S3 connection is set up in Airflow with the ID 'aws_conn_id'.
    """
    os.makedirs(local_dir, exist_ok = True)
    s3_hook = S3Hook(aws_conn_id = aws_conn_id)
    prefix = folder
    keys = s3_hook.list_keys(bucket_name = bucket, prefix = prefix)
    if not keys:
        logger.error(f"No files found in bucket {bucket} with prefix {prefix}.")
        raise AirflowException(f"No files found in bucket {bucket} with prefix {prefix}")
    
    local_files = {}

    for key in keys:
        if not key.lower().endswith(f".{file_type}"):
            continue
        s3_obj = s3_hook.get_key(key, bucket_name = bucket)
        content = s3_obj.get()['Body'].read().decode('utf-8')
        try:
            if file_type == "csv":
                df = pd.read_csv(io.StringIO(content))
            elif file_type == "json":
                df = pd.read_json(io.StringIO(content), orient = "records")
            else: 
                logger.error(f"Unsupported file type: {file_type}. Supported types are 'csv' and 'json'.")
                raise AirflowException(f"Unsupported file type: {file_type}. Supported types are 'csv' and 'json'.")
        except Exception as e:
            logger.exception(f"Error reading file {key} from S3 bucket {bucket}.")
            raise

        filename = os.path.basename(key)
        local_path = os.path.join(local_dir, filename)
        # Remove the file if it exists
        if os.path.exists(local_path):
            os.remove(local_path)
            logger.info(f"Removed existing file {local_path}.")

        try:
            if file_type == "csv":
                df.to_csv(local_path, index = False)
            elif file_type == "json":
                df.to_json(local_path, orient = "records", lines = True)
        except Exception:
            logger.exception(f"Error saving file {local_path} locally.")
            raise
        
        local_files[filename] = local_path
        logger.info(f"File {key} saved locally as {local_path}.")

    return local_files


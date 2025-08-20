import pandas as pd
from airflow.decorators import dag, task, task_group
from airflow.utils import yaml
from pendulum import datetime

from include.etl.extract import extract_data_from_s3
from include.etl.transform import (enrich_merged_data, peak_sales_hour_per_region_category, 
    revenue_by_region, seasonal_sales_analysis, transform_products_data, 
    transform_sales_data, merge_sales_and_products, products_by_revenue, 
    order_status_breakdown)
from include.etl.load import load_data_to_snowflake
with open("include/config.yaml") as file:
    config = yaml.safe_load(file)

aws_folder = config["s3"]["folder"]
aws_bucket = config["s3"]["bucket"]
aws_conn_id = config["aws_conn_id"]

@dag (
    dag_id = "retail_etl_dag",
    schedule = None,
    start_date = datetime (2025, 1, 1),
    catchup = False,
    tags = ["retail", "etl"]
)

def retail_etl_dag():
    @task_group(group_id = "extract_group")
    def extract_group():  
        @task()
        def extract_csv_data(bucket: str, folder: str, aws_conn_id: str) -> dict:
            return extract_data_from_s3(bucket = bucket, folder = folder, aws_conn_id = aws_conn_id, file_type = "csv")

        @task()
        def extract_json_data(bucket: str, folder:str, aws_conn_id: str) -> dict:
            return extract_data_from_s3(bucket = bucket, folder = folder, aws_conn_id = aws_conn_id, file_type = "json")

        @task()
        def get_sales_file(files: dict) -> str:
            for filename, path in files.items():
                if "sales" in filename.lower():
                    df = pd.read_csv(path)
                    return df.to_json(orient = "split", date_format = "iso")
            raise ValueError("No sales data file found in the provided files.")
        
        @task()
        def get_products_file(files: dict) -> str:
            for filename, path in files.items():
                if "product" in filename.lower():
                    df = pd.read_json(path, orient = "records", lines = True) 
                    return df.to_json(orient = "split", date_format = "iso")
            raise ValueError("No product data file found in the provided files.")
        
        sales_file = extract_csv_data(bucket = aws_bucket, folder = aws_folder, aws_conn_id = aws_conn_id)
        products_file = extract_json_data(bucket = aws_bucket, folder = aws_folder, aws_conn_id = aws_conn_id)
        sales_json = get_sales_file(files = sales_file)
        products_json = get_products_file(files = products_file)

        return {"sales_json": sales_json, "products_json": products_json}

    @task_group(group_id = "transform_group")
    def transform_group(sales_json: str, products_json: str):

        @task
        def transform_sales_data_task(sales_json: str) -> str:
            sales_df = pd.read_json(sales_json, orient = "split")
            sales_df = transform_sales_data(sales_df)
            return sales_df.to_json(orient = "split", date_format = "iso")
        
        @task
        def transform_products_data_task(products_json: str) -> str:
            products_df = pd.read_json(products_json, orient = "split")
            products_df = transform_products_data(products_df)
            return products_df.to_json(orient = "split", date_format = "iso")

        @task
        def merge_data_task(sales_json: str, products_json: str) -> str:
            sales_df = pd.read_json(sales_json, orient = "split")
            products_df = pd.read_json(products_json, orient = "split")
            merged_df = merge_sales_and_products(sales_df, products_df)
            return merged_df.to_json(orient = "split", date_format = "iso")

        @task
        def enrich_data_task(merged_json: str) -> str:
            merged_df = pd.read_json(merged_json, orient = "split")
            enriched_df = enrich_merged_data(merged_df)
            return enriched_df.to_json(orient = "split", date_format = "iso")

        transformed_sales = transform_sales_data_task(sales_json = sales_json)
        transformed_products = transform_products_data_task(products_json = products_json)
        merged_data = merge_data_task(sales_json = transformed_sales, products_json = transformed_products)
        enriched_data = enrich_data_task(merged_json = merged_data)
        return {"sales_json": transformed_sales, "products_json": transformed_products,
                 "merged_json": merged_data, "enriched_json": enriched_data}


    @task_group(group_id = "analysis_group")
    def analysis_group(enriched_json: str):
        @task
        def peak_sales_hour_task(enriched_json: str) -> str:
            df = pd.read_json(enriched_json, orient = "split")
            peak_sales_hours = peak_sales_hour_per_region_category(df)
            return peak_sales_hours.to_json(orient = "split", date_format = "iso")
        
        @task
        def products_by_revenue_task(enriched_json: str) -> str:
            merged_df = pd.read_json(enriched_json, orient = "split")
            revenue_df = products_by_revenue(merged_df)
            return revenue_df.to_json(orient = "split", date_format = "iso")
        
        @task
        def seasonal_sales_task(enriched_json: str) -> str:
            merged_df = pd.read_json(enriched_json, orient = "split")
            seasonal_df = seasonal_sales_analysis(merged_df)
            return seasonal_df.to_json(orient = "split", date_format = "iso")
        
        @task
        def region_revenue_task(enriched_json: str) -> str:
            merged_df = pd.read_json(enriched_json, orient = "split")
            region_revenue_df = revenue_by_region(merged_df)
            return region_revenue_df.to_json(orient = "split", date_format = "iso")
                    
        @task
        def order_status_breakdown_task(enriched_json: str) -> str:
            merged_df = pd.read_json(enriched_json, orient = "split")
            status_breakdown_df = order_status_breakdown(merged_df)
            return status_breakdown_df.to_json(orient = "split", date_format = "iso")
    
        peak_sales_hours = peak_sales_hour_task(enriched_json = enriched_json)
        products_revenue = products_by_revenue_task(enriched_json = enriched_json)
        seasonal_sales = seasonal_sales_task(enriched_json = enriched_json)
        region_revenue = region_revenue_task(enriched_json = enriched_json)
        order_statuses = order_status_breakdown_task(enriched_json = enriched_json)

        return {
            "peak_sales_hours": peak_sales_hours,
            "products_revenue": products_revenue,
            "seasonal_sales": seasonal_sales,
            "region_revenue": region_revenue,
            "order_status_breakdown": order_statuses
        }

    @task_group(group_id = "load_group")
    def load_group(data_dict: dict):
        @task
        def load_to_snowflake_task(df_json: str, database: str, schema: str, table: str, snowflake_conn_id: str) -> None:
            df = pd.read_json(df_json, orient = "split")
            load_data_to_snowflake(df = df, database = database, schema = schema, table = table)

        targets = config["snowflake"]["targets"]
        conn_id = config["snowflake"]["conn_id"]
        db = config["snowflake"]["database"]

        for key, target in targets.items():
            if key in data_dict:
                load_to_snowflake_task.override(task_id=f"load_{key}_to_snowflake")(
                    df_json = data_dict[key],
                    database = db,
                    schema = target["schema"],
                    table = target["table"],
                    snowflake_conn_id = conn_id
                )
            else:
                raise ValueError(f"Data for {key} not found in the provided data dictionary.")
            
    extract_result = extract_group()
    transform_result = transform_group(
        sales_json = extract_result["sales_json"],
        products_json = extract_result["products_json"]
    )
    analysis_result = analysis_group(enriched_json = transform_result["enriched_json"])

    load_data = {
        "sales": transform_result["sales_json"],
        "products": transform_result["products_json"],
        "merged": transform_result["merged_json"],
        "enriched": transform_result["enriched_json"],
        "peak": analysis_result["peak_sales_hours"],
        "products_revenue": analysis_result["products_revenue"],
        "seasonal": analysis_result["seasonal_sales"],
        "region": analysis_result["region_revenue"],
        "order": analysis_result["order_status_breakdown"]
    }

    load_group(data_dict = load_data)



retail_etl_dag()
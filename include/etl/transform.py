import logging
import pandas as pd

from include.validations.sales_schema import validate_sales_input, validate_sales_output
from include.validations.products_schema import validate_product_input, validate_product_output
from include.validations.enriched_schema import validate_enrich_output
from include.validations.merged_schema import validate_merge_output
from include.validations.peak_hours_schema import validate_peak_hours_output
from include.validations.products_revenue_schema import validate_products_revenue_output
from include.validations.region_revenue_schema import validate_region_revenue_output
from include.validations.seasonal_sales_schema import validate_seasonal_sales_output
from include.validations.status_breakdown_schema import validate_order_status_output



logger = logging.getLogger(__name__)


def transform_sales_data(sales_df: pd.DataFrame) -> pd.DataFrame:
    """
    Transform and clean sales data by validating input schema, normalizing column names and values (for region),
    ensuring data types are consistent, and validating output schema.
    Returns the transformed DataFrame.
    """
    logger.info("Starting transformation of sales data.")
    sales_df = validate_sales_input(sales_df)
    sales_df.columns = sales_df.columns.str.strip().str.lower().str.replace(" ", "_") 
    sales_df.rename(columns = {"qty": "quantity", "time_stamp": "timestamp"}, inplace = True) 
    sales_df["region"] = sales_df["region"].str.strip().str.lower() 
    sales_df = sales_df.dropna()  
    sales_df = sales_df[(sales_df["price"] > 0) & (sales_df["quantity"] > 0)] 
    sales_df = sales_df.drop_duplicates()
    sales_df["timestamp"] = pd.to_datetime(sales_df["timestamp"], errors = "coerce") 
    sales_df["total_sales"] = sales_df["quantity"] * sales_df["price"] * (1 - sales_df["discount"].fillna(0) / 100) 
    logger.info("Transformation of sales data completed successfully.")
    return validate_sales_output(sales_df) 


def transform_products_data(products_df: pd.DataFrame) -> pd.DataFrame:
    """
    Transform and clean products data by validation, normalization, and ensuring data types are consistent.
    """
    logger.info("Starting transformation of products data.")
    products_df = validate_product_input(products_df)
    products_df.columns = products_df.columns.str.strip().str.lower().str.replace(" ", "_")
    products_df["brand"] = products_df["brand"].str.upper()
    products_df["category"] = products_df["category"].str.lower()
    products_df["launch_date"] = pd.to_datetime(products_df["launch_date"], errors = "coerce").dt.date
    products_df = products_df.dropna()
    products_df = products_df.drop_duplicates()
    logger.info("Transformation of products data completed successfully.")
    return validate_product_output(products_df)
    

def merge_sales_and_products(sales_df: pd.DataFrame, products_df: pd.DataFrame) -> pd.DataFrame:
    """
    Merge sales and products data on product_id.
    """
    logger.info("Starting merge of sales and products data.")
    merged_df = sales_df.merge(products_df, left_on = "product_id", right_on = "product_id", how = "inner")
    merged_df["launch_date"] = pd.to_datetime(merged_df["launch_date"], errors = "coerce").dt.date
    logger.info("Merge of sales and products data completed successfully.")
    return validate_merge_output(merged_df)


def enrich_merged_data(merged_df: pd.DataFrame) -> pd.DataFrame:
    """
    Enrich merged data with additional features such as month, weekday, hour, and sales bucket.
    """
    logger.info("Starting enrichment of merged data.")
    merged_df["month"] = merged_df["timestamp"].dt.to_period("M").astype(str)  
    merged_df["weekday"] = merged_df["timestamp"].dt.day_name()
    merged_df["hour"] = merged_df["timestamp"].dt.hour.astype("int64")
    merged_df["sales_bucket"] = pd.cut(
        merged_df["total_sales"], 
        bins = [0, 100, 500, float("inf")], 
        labels = ["low", "medium", "high"])
    merged_df["launch_date"] = pd.to_datetime(merged_df["launch_date"], errors = "coerce").dt.date
    logger.info("Enrichment of merged data completed successfully.")
    return validate_enrich_output(merged_df)


def peak_sales_hour_per_region_category(df: pd.DataFrame) -> pd.DataFrame:
    """
    Calculate peak sales hour per region and category.
    """
    logger.info("Calculating peak sales hour per region and category.")
    peak_hours = (df.groupby(["region", "category", "hour"])["total_sales"].sum().reset_index()
                    .rename(columns = {"total_sales": "hourly_sales"})
                )
    peak_hours = peak_hours.loc[peak_hours.groupby(["region", "category"])["hourly_sales"].idxmax()].reset_index(drop = True)
    logger.info("Peak sales hour calculation completed successfully.")
    return validate_peak_hours_output(peak_hours)
    
def products_by_revenue (df: pd.DataFrame) -> pd.DataFrame:
    """
    Calculate total revenue by product and its category and brand.
    Calculate average rating and classify into performance tiers based on total revenue.
    """
    logger.info("Calculating total revenue by product, category, and brand.")
    revenue_df = (df.groupby(["product_id", "category", "brand"])
                    .agg(total_revenue = ("total_sales", "sum"),
                         total_units_sold = ("quantity", "sum"),
                         average_rating = ("rating", "mean"),
                         )
                    .reset_index()
                )
    revenue_df["performance_tier"] = pd.cut(
        revenue_df["total_revenue"],
        bins = [10000, 20000, 30000, float("inf")],
        labels = ["Low Performer", "Average", "Bestseller"]
    )
    logger.info("Total revenue by product, category, and brand calculated successfully.")
    return validate_products_revenue_output(revenue_df)


def seasonal_sales_analysis(df: pd.DataFrame) -> pd.DataFrame:
    """
    Seasonal Sales Patterns by Quarter and Category.
    """
    df["quarter"] = df["timestamp"].dt.to_period("Q").astype(str)
    seasonal_df = (df.groupby(["quarter", "category"]).agg(
        total_sales = ("total_sales", "sum"),
        total_units_sold = ("quantity", "sum")
    ).reset_index())
    logger.info("Seasonal sales analysis completed successfully.")
    return validate_seasonal_sales_output(seasonal_df)


def revenue_by_region(df: pd.DataFrame) -> pd.DataFrame:
    """
    Calculate total revenue per region, each rgion's share and cumulative share.
    """
    logger.info("Calculating revenue by region, share and cumulative share.")
    region_revenue = (df.groupby("region")["total_sales"].sum().reset_index()
                      .rename(columns = {"total_sales": "total_revenue"})
                      .sort_values(by = "total_revenue", ascending = False)
                      )
    region_revenue["share"] = region_revenue["total_revenue"] / (region_revenue["total_revenue"].sum() or 1)
    region_revenue["cumulative_share"] = region_revenue["share"].cumsum()
    logger.info("Revenue by region, share and cumulative share calculated successfully.")
    return validate_region_revenue_output(region_revenue)


def order_status_breakdown(df: pd.DataFrame) -> pd.DataFrame:
    """
    Track how orders move through statuses by week.
    Each status becomes its own columns, indexed by week.
    """
    logger.info("Calculating order status breakdown.")
    # Extract week from timestamp
    df["week"] = df["timestamp"].dt.to_period("W").astype(str)
    status_counts = (df.groupby(["week", "order_status"])
                     .size()
                     .reset_index(name = "order_count"))
    status_pivot_df = status_counts.pivot(
        index = "week",
        columns = "order_status",
        values = "order_count"
    ).fillna(0).astype(int).reset_index()
    status_pivot_df.columns.name = None
    expected_statuses = ["Completed", "Shipped", "Pending", "Returned"]
    for status in expected_statuses:
        if status not in status_pivot_df.columns:
            status_pivot_df[status] = 0
    
    status_pivot_df = status_pivot_df[["week"] + expected_statuses]
    logger.info("Order status breakdown calculated successfully.")
    return validate_order_status_output(status_pivot_df)





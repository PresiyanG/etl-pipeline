import logging
import pandas as pd
import pandera.pandas as pa

from pandera.pandas import Column, Check
from pandera.errors import SchemaError


logger = logging.getLogger(__name__)

product_input_schema = pa.DataFrameSchema({
    "product_id": Column(int),
    "category": Column(str),
    "brand": Column(str),
    "rating": Column(float),
    "in_stock": Column(bool),
    "launch_date": Column(pa.Date)
})


product_output_schema = pa.DataFrameSchema({
    "product_id": Column(int),
    "category": Column(str, checks = Check.str_matches(r"^[a-z]+$")),  
    "brand": Column(str, checks = Check.str_matches(r"^[A-Z]+$")),  
    "rating": Column(float),
    "in_stock": Column(bool),
    "launch_date": Column(pa.Date)
})



def validate_product_input(df: pd.DataFrame):
    try:
        return product_input_schema.validate(df)
    except SchemaError as e:
        logger.error(f"Product input validation failed: {e}")
        return df

def validate_product_output(df: pd.DataFrame):
    return product_output_schema.validate(df)
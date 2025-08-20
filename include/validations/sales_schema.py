import logging
import pandas as pd
import pandera.pandas as pa

from pandera.pandas import Column, Check
from pandera.errors import SchemaError


logger = logging.getLogger(__name__)


sales_input_schema = pa.DataFrameSchema({
    "sales id": Column(int),
    "proDuct Id": Column(int),
    "Region": Column(str, nullable = True),
    "qty": Column(int),
    "Price": Column(float),
    "Time stamp": Column(pa.DateTime),
    "discount": Column(float),
    "order_status": Column(str)
})

sales_output_schema = pa.DataFrameSchema({
    "sales_id": Column(int),
    "product_id": Column(int),
    "region": Column(str, checks = Check.str_matches(r"^[a-z]+$")),
    "quantity": Column(int, checks = Check.gt(0)),
    "price": Column(float, checks = Check.gt(0)),
    "timestamp": Column(pa.DateTime),
    "discount": Column(float),
    "order_status": Column(str),
    "total_sales": Column(float)
})

def validate_sales_input(df: pd.DataFrame):
    try:
        return sales_input_schema.validate(df)
    except SchemaError as e:
        logger.error(f"Sales input validation failed: {e}")
        return df

def validate_sales_output(df: pd.DataFrame):
    return sales_output_schema.validate(df)
import logging
import pandas as pd
import pandera.pandas as pa

from pandera.pandas import Column, Check
from pandera.errors import SchemaError


logger = logging.getLogger(__name__)


enrich_output_schema = pa.DataFrameSchema({
    "sales_id": Column(int),
    "product_id": Column(int),
    "region": Column(str, checks = Check.str_matches(r"^[a-z]+$")),
    "quantity": Column(int, checks = Check.gt(0)),
    "price": Column(float, checks = Check.gt(0)),
    "timestamp": Column(pa.DateTime),
    "discount": Column(float),
    "order_status": Column(str),
    "total_sales": Column(float),
    "category": Column(str, checks = Check.str_matches(r"^[a-z]+$")),  
    "brand": Column(str, checks = Check.str_matches(r"^[A-Z]+$")),  
    "rating": Column(float),
    "in_stock": Column(bool),
    "launch_date": Column(pa.Date),
    "month": Column(str),
    "weekday": Column(str),
    "hour": Column(int, checks = Check.in_range(0, 23)),
    "sales_bucket": Column(str)
})


def validate_enrich_output(df: pd.DataFrame) -> pd.DataFrame:
    return enrich_output_schema.validate(df)
import logging
import pandas as pd
import pandera.pandas as pa

from pandera.pandas import Column, Check
from pandera.errors import SchemaError


logger = logging.getLogger(__name__)


products_revenue_schema = pa.DataFrameSchema({
    "product_id": Column(int),
    "category": Column(str),
    "brand": Column(str),
    "total_revenue": Column(float, checks=Check.ge(0.0)),
    "total_units_sold": Column(int, checks=Check.ge(0)),
    "average_rating": Column(float, checks=Check.ge(0.0)),
    "performance_tier": Column(str, checks = Check.isin(["Low Performer", "Average", "Bestseller"])),
})


def validate_products_revenue_output(df: pd.DataFrame) -> pd.DataFrame:
    return products_revenue_schema.validate(df)

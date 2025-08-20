import logging
import pandas as pd
import pandera.pandas as pa

from pandera.pandas import Column, Check
from pandera.errors import SchemaError


logger = logging.getLogger(__name__)


seasonal_sales_schema = pa.DataFrameSchema({
    "quarter": Column(str),
    "category": Column(str),
    "total_sales": Column(float, checks=Check.gt(0)),
    "total_units_sold": Column(int, checks=Check.gt(0))
})


def validate_seasonal_sales_output(df: pd.DataFrame) -> pd.DataFrame:
    return seasonal_sales_schema.validate(df)


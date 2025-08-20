import logging
import pandas as pd
import pandera.pandas as pa

from pandera.pandas import Column, Check
from pandera.errors import SchemaError



status_breakdown_schema = pa.DataFrameSchema({
    "week": Column(str),
    "Completed": Column(int, checks=Check.ge(0)),
    "Shipped": Column(int, checks=Check.ge(0)),
    "Pending": Column(int, checks=Check.ge(0)),
    "Returned": Column(int, checks=Check.ge(0))
})

def validate_order_status_output(df: pd.DataFrame) -> pd.DataFrame:
    return status_breakdown_schema.validate(df)

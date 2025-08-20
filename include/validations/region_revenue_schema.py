import pandas as pd
import pandera.pandas as pa

from pandera.pandas import Column, Check
from pandera.errors import SchemaError



region_revenue_schema = pa.DataFrameSchema({
    "region": Column(str),
    "total_revenue": Column(float, checks=Check.gt(0)),
    "share": Column(float, checks=[Check.ge(0), Check.le(1)]),
    "cumulative_share": Column(float, checks=Check.ge(0))
})

def validate_region_revenue_output(df: pd.DataFrame) -> pd.DataFrame:
    return region_revenue_schema.validate(df)
    


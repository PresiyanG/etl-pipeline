import logging
import pandas as pd
import pandera.pandas as pa

from pandera.pandas import Column, Check
from pandera.errors import SchemaError


logger = logging.getLogger(__name__)


peak_hours_schema = pa.DataFrameSchema({
    "region": Column(str),
    "category": Column(str),
    "hour": Column(int, checks = Check.in_range(0, 23)),
    "hourly_sales": Column(float, checks = Check.gt(0))
})


def validate_peak_hours_output(df: pd.DataFrame) -> pd.DataFrame:
    return peak_hours_schema.validate(df)

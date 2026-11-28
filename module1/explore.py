import os

import pandas as pd
from sqlalchemy import create_engine

# Tell pandas the type of each column, so it doesn't guess wrong
dtype = {
    "VendorID": "Int64",
    "passenger_count": "Int64",
    "trip_distance": "float64",
    "RatecodeID": "Int64",
    "store_and_fwd_flag": "string",
    "PULocationID": "Int64",
    "DOLocationID": "Int64",
    "payment_type": "Int64",
    "fare_amount": "float64",
    "extra": "float64",
    "mta_tax": "float64",
    "tip_amount": "float64",
    "tolls_amount": "float64",
    "improvement_surcharge": "float64",
    "total_amount": "float64",
    "congestion_surcharge": "float64",
}
parse_dates = ["tpep_pickup_datetime", "tpep_dropoff_datetime"]

df = pd.read_csv(
    "yellow_tripdata_2021-01.csv.gz",
    nrows=100,
    dtype=dtype,
    parse_dates=parse_dates,
)

print(df.dtypes)
print(df.head(3))

# Connection settings come from environment variables (see .env), not from the code
user = os.environ["POSTGRES_USER"]
password = os.environ["POSTGRES_PASSWORD"]
host = os.getenv("POSTGRES_HOST", "localhost")
port = os.getenv("POSTGRES_PORT", "5432")
db = os.environ["POSTGRES_DB"]

engine = create_engine(f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db}")
print(pd.io.sql.get_schema(df, name="yellow_taxi_data", con=engine))
"""Load NY taxi CSV data into Postgres, in chunks, idempotently."""

import argparse
import io
import time

import pandas as pd
from sqlalchemy import create_engine, text

# Fixed column types, so every chunk has the same schema
DTYPE = {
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
PARSE_DATES = ["tpep_pickup_datetime", "tpep_dropoff_datetime"]


def copy_chunk(conn, table, chunk):
    """Bulk-load one chunk with Postgres COPY (much faster than INSERT)."""
    buffer = io.StringIO()
    chunk.to_csv(buffer, index=False, header=False)  # missing values -> empty -> NULL
    buffer.seek(0)

    columns = ", ".join(f'"{c}"' for c in chunk.columns)
    sql = f'COPY "{table}" ({columns}) FROM STDIN WITH (FORMAT csv)'

    # Raw psycopg2 cursor on the SAME connection, so it stays in our transaction
    with conn.connection.cursor() as cur:
        cur.copy_expert(sql, buffer)


def parse_args():
    parser = argparse.ArgumentParser(
        description="Load NY taxi CSV data into Postgres."
    )
    parser.add_argument("--user", required=True, help="Postgres user")
    parser.add_argument("--password", required=True, help="Postgres password")
    parser.add_argument("--host", default="localhost", help="Postgres host")
    parser.add_argument("--port", type=int, default=5432, help="Postgres port")
    parser.add_argument("--db", required=True, help="Database name")
    parser.add_argument("--table", required=True, help="Target table name")
    parser.add_argument("--file", required=True, help="Path to the .csv or .csv.gz file")
    parser.add_argument("--chunksize", type=int, default=100_000, help="Rows per chunk")
    return parser.parse_args()


def main():
    args = parse_args()

    url = f"postgresql+psycopg2://{args.user}:{args.password}@{args.host}:{args.port}/{args.db}"
    engine = create_engine(url)

    # Fail fast: check the connection before reading the file
    with engine.connect() as conn:
        print("Connected to:", conn.execute(text("SELECT version();")).scalar())

    chunks = pd.read_csv(
        args.file,
        dtype=DTYPE,
        parse_dates=PARSE_DATES,
        chunksize=args.chunksize,
    )

    total_rows = 0
    start = time.time()

    # One transaction for the whole load: all rows are committed, or none are
    with engine.begin() as conn:
        for i, chunk in enumerate(chunks, start=1):
            if i == 1:
                # Empty DataFrame with the right columns -> (re)create an empty table
                chunk.head(0).to_sql(
                    name=args.table, con=conn, if_exists="replace", index=False
                )
                print(f"Created table {args.table}")

            copy_chunk(conn, args.table, chunk)
            total_rows += len(chunk)
            print(f"chunk {i}: inserted {len(chunk)} rows "
                  f"(total {total_rows}, {time.time() - start:.0f}s)")

    print(f"Done. Committed {total_rows} rows into {args.table}.")

    # Verify: the database must hold exactly the rows we read from the file
    with engine.connect() as conn:
        db_rows = conn.execute(text(f'SELECT COUNT(*) FROM "{args.table}"')).scalar()

    if db_rows != total_rows:
        raise SystemExit(f"Row count mismatch: file={total_rows}, table={db_rows}")
    print(f"Verified: table {args.table} has {db_rows} rows (matches the file).")


if __name__ == "__main__":
    main()

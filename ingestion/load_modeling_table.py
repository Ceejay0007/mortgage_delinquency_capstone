"""This copy the Gold modeling table from Athena into local PostgreSQL for model training."""
import os
import awswrangler as wr
import boto3
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()

# first, it reads the modeling table from Athena into a DataFrame
df = wr.athena.read_sql_query(
    "SELECT * FROM modeling_table",
    database="mortgage_gold",
    s3_output=f"s3://{os.environ['S3_BUCKET'].strip()}/athena-results/",
    boto3_session=boto3.Session(region_name="us-east-2"),
)
print(f"Read {len(df):,} rows from Athena")

# Then it Writes it to PostgreSQL (replace the table each run, so reruns are safe)
engine = create_engine(
    f"postgresql+psycopg2://{os.environ['POSTGRES_USER']}:{os.environ.get('POSTGRES_PASSWORD', '')}"
    f"@localhost:5432/mortgage_capstone"
)
df.to_sql("modeling_table", engine, if_exists="replace", index=False, chunksize=2000, method="multi")

# 3) Check every row arrived
with engine.connect() as conn:
    count = conn.execute(text("SELECT COUNT(*) FROM modeling_table")).scalar()
if count != len(df):
    raise ValueError(f"Expected {len(df):,} rows, found {count:,}")
print(f"Done: {count:,} rows in PostgreSQL")
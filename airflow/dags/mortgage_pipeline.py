from datetime import datetime

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator

# go to the project folder before every command
GO = "cd /Users/conrad/Desktop/mortgage_delinquency_capstone && "
PYTHON = "/opt/anaconda3/envs/capstone/bin/python"
DBT = "/opt/anaconda3/envs/capstone/bin/dbt"

with DAG(
    dag_id="mortgage_pipeline",
    schedule="@monthly",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
) as dag:

    # step 1) get the raw data into S3 (Bronze)
    ingest_fred = BashOperator(
        task_id="ingest_fred",
        bash_command=GO + PYTHON + " -m ingestion.fred_ingestion",
    )
    ingest_freddie = BashOperator(
        task_id="ingest_freddie",
        bash_command=GO + PYTHON + " -m ingestion.freddie_mac_ingestion --release 2026Q2",
    )

    # step 2) copy my Glue scripts to S3
    upload_fred_script = BashOperator(
        task_id="upload_fred_script",
        bash_command=GO + "aws s3 cp glue/fred_silver.py s3://conrad-mortgage-capstone-2026/scripts/glue/fred_silver.py",
    )
    upload_freddie_script = BashOperator(
        task_id="upload_freddie_script",
               bash_command=GO + "aws s3 cp glue/freddie_mac_silver.py s3://conrad-mortgage-capstone-2026/scripts/glue/freddie_mac_silver.py",
    )

    # step 3) run the Glue jobs to clean the data (Silver)
    run_fred_glue = GlueJobOperator(
        task_id="run_fred_glue",
        job_name="fred_silver",
        region_name="us-east-2",
    )
    run_freddie_glue = GlueJobOperator(
        task_id="run_freddie_glue",
        job_name="freddie_mac_silver",
        region_name="us-east-2",
    )

    # step 4) build and test the Gold tables
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=GO + "cd dbt && " + DBT + " run",
    )
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=GO + "cd dbt && " + DBT + " test",
    )

    # step 5) copy the modeling table into Postgres
    load_postgres = BashOperator(
        task_id="load_postgres",
        bash_command=GO + PYTHON + " ingestion/load_modeling_table.py",
    )

    # the order the steps run in
    ingest_fred >> upload_fred_script >> run_fred_glue
    ingest_freddie >> upload_freddie_script >> run_freddie_glue
    [run_fred_glue, run_freddie_glue] >> dbt_run >> dbt_test >> load_postgres
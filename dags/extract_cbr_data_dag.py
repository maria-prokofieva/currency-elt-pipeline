from airflow import DAG
from datetime import datetime, date
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
import xmltodict
import pyarrow as pa
import pyarrow.parquet as pq
from airflow.providers.postgres.hooks.postgres import PostgresHook



def save_rates_to_minio(ti):
    xml_data = ti.xcom_pull(task_ids="get_rates_task")
    hook = S3Hook(aws_conn_id="minio_conn")
    hook.load_string(
        string_data=xml_data,
        bucket_name="currency-data",
        key="raw/rates.xml",
        replace=True
    )

def convert_xml_to_parquet():
    hook = S3Hook(aws_conn_id="minio_conn")
    raw_data = hook.read_key(
        bucket_name="currency-data",
        key="raw/rates.xml"
    )
    data = xmltodict.parse(raw_data)
    valutes = data['ValCurs']['Valute']
    
    for v in valutes:
        v["id"] = v["@ID"]
        del v["@ID"]
        v["NumCode"] = int(v["NumCode"])
        v["Nominal"] = int(v["Nominal"])
        v["Value"] = float(v["Value"].replace(',','.'))
        v["VunitRate"] = float(v["VunitRate"].replace(',','.'))

    table = pa.Table.from_pylist(valutes)
    pq.write_table(table, "/tmp/currency.parquet")
    table = pq.read_table("/tmp/currency.parquet")

    # print(table.num_rows)
    # print(table.schema)
    # print(table.to_pylist()[:3])


def save_parquet_to_minio():
    hook = S3Hook(aws_conn_id="minio_conn")

    hook.load_file(
        filename="/tmp/currency.parquet",
        bucket_name="currency-data",
        key="curated/rates.parquet",
        replace=True
    )

def load_parquet_to_postgres():
    hook = S3Hook(aws_conn_id="minio_conn")

    local_file = hook.download_file(
        key="curated/rates.parquet",
        bucket_name="currency-data"
    )
    table = pq.read_table(local_file)
    rows = table.to_pylist()
    pg_rows = []

    for row in rows:
        pg_rows.append(
            (
                row["id"],
                row["NumCode"],
                row["CharCode"],
                row["Nominal"],
                row["Name"],
                row["Value"],
                row["VunitRate"],
                date.today(),
            )
        )
    
    pg_hook = PostgresHook(postgres_conn_id="postgres_local")

    pg_hook.insert_rows(
        table="currency_rates",
        rows=pg_rows
    )

with DAG(
    dag_id="cbr_currency_rates_to_minio_dag",
    start_date=datetime(2026, 1, 13),
    schedule=None,
    catchup=False,
)as dag:

    task_1 = HttpOperator (
        task_id="get_rates_task",
        http_conn_id="cbr_api",
        method="GET",
        endpoint="scripts/XML_daily.asp",
        data={"date_req": "03/03/2026"},
        log_response=True
    )

    task_2 = PythonOperator(
        task_id="save_rates_to_minio_task",
        python_callable=save_rates_to_minio
    )

    task_3 = PythonOperator(
        task_id="xml_to_parquet_task",
        python_callable= convert_xml_to_parquet
    )

    task_4 = PythonOperator(
        task_id="save_parquet_to_minio_task",
        python_callable=save_parquet_to_minio
    )

    task_5 = PythonOperator(
        task_id="parquet_to_postgres_task",
        python_callable=load_parquet_to_postgres
    )

    task_1 >> task_2 >> task_3 >> task_4 >> task_5




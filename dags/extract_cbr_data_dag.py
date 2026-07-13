from airflow import DAG
from datetime import datetime, date
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.standard.operators.python import PythonOperator, BranchPythonOperator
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

def check_currency_date(ti, logical_date):
    xml_data = ti.xcom_pull(task_ids="get_rates_task")
    data = xmltodict.parse(xml_data)
    xml_date = data["ValCurs"]["@Date"]
    expected_date = logical_date.strftime("%d.%m.%Y")
    if xml_date == expected_date:
        return "save_rates_to_minio_task"
    else:
        return "notify_incorrect_currency_date_task"

def notify_incorrect_currency_date():
    print("The current exchange date does not match the expected one")

def convert_xml_to_parquet():
    hook = S3Hook(aws_conn_id="minio_conn")
    raw_data = hook.read_key(
        bucket_name="currency-data",
        key="raw/rates.xml"
    )
    data = xmltodict.parse(raw_data)

    date_string = data["ValCurs"]["@Date"]
    dt = datetime.strptime(date_string, "%d.%m.%Y")
    currency_date = dt.date()

    valutes = data['ValCurs']['Valute']
    
    for v in valutes:
        v["id"] = v["@ID"]
        del v["@ID"]
        v["NumCode"] = int(v["NumCode"])
        v["Nominal"] = int(v["Nominal"])
        v["Value"] = float(v["Value"].replace(',','.'))
        v["VunitRate"] = float(v["VunitRate"].replace(',','.'))
        v["currency_date"] = currency_date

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
                row["currency_date"],
            )
        )

    print(rows[0])
    
    pg_hook = PostgresHook(postgres_conn_id="postgres_local")

    pg_hook.insert_rows(
        table="currency_rates",
        rows=pg_rows
    )

with DAG(
    dag_id="cbr_currency_rates_to_postgres_dag",
    start_date=datetime(2021, 1, 1),
    schedule="@daily",
    catchup=True,
)as dag:

    task_get_rates_task = HttpOperator (
        task_id="get_rates_task",
        http_conn_id="cbr_api",
        method="GET",
        endpoint="scripts/XML_daily.asp",
        data={"date_req": "{{ logical_date.strftime('%d/%m/%Y') }}"},
        log_response=True
    ) 

    task_save_rates_to_minio = PythonOperator(
        task_id="save_rates_to_minio_task",
        python_callable=save_rates_to_minio
    )

    task_xml_to_parquet = PythonOperator(
        task_id="xml_to_parquet_task",
        python_callable=convert_xml_to_parquet
    )

    task_save_parquet_to_minio = PythonOperator(
        task_id="save_parquet_to_minio_task",
        python_callable=save_parquet_to_minio
    )

    task_parquet_to_postgres = PythonOperator(
        task_id="parquet_to_postgres_task",
        python_callable=load_parquet_to_postgres
    )

    task_check_currency_date = BranchPythonOperator(
        task_id="check_currency_date_task",
        python_callable=check_currency_date
    )

    task_notify_incorrect_currency_date = PythonOperator(
        task_id="notify_incorrect_currency_date_task",
        python_callable=notify_incorrect_currency_date
    )

    task_get_rates_task >> task_check_currency_date

    task_check_currency_date >>[
        task_notify_incorrect_currency_date,
        task_save_rates_to_minio
    ]

    task_save_rates_to_minio >> task_xml_to_parquet >> task_save_parquet_to_minio >> task_parquet_to_postgres 

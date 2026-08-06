from airflow import DAG
from datetime import datetime, date
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.standard.operators.python import PythonOperator, ShortCircuitOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
import xmltodict
import pyarrow as pa
import pyarrow.parquet as pq
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.smtp.operators.smtp import EmailOperator
import logging
log = logging.getLogger(__name__)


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

    mismatch = xml_date != expected_date

    if mismatch:
        log.warning(
            "Requested date %s, CBR returned %s",
            expected_date,
            xml_date,
        )
    
    return mismatch
    

def should_send_date_mismatch_email(ti):
    result = ti.xcom_pull(task_ids="check_currency_date_task")
    return result

def convert_xml_to_parquet(logical_date):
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
    pq.write_table(table, f"/tmp/currency_{logical_date:%Y%m%d}.parquet")
    table = pq.read_table(f"/tmp/currency_{logical_date:%Y%m%d}.parquet")

    # print(table.num_rows)
    # print(table.schema)
    # print(table.to_pylist()[:3])


def save_parquet_to_minio(logical_date):
    hook = S3Hook(aws_conn_id="minio_conn")

    hook.load_file(
        filename=f"/tmp/currency_{logical_date:%Y%m%d}.parquet",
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
                date.today(),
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
    start_date=datetime(2026, 5, 1),
    schedule="@daily",
    catchup=True,
)as dag:

    task_get_rates_task = HttpOperator (
        task_id="get_rates_task",
        http_conn_id="cbr_api",
        method="GET",
        endpoint="scripts/XML_daily.asp",
        data={"date_req": "{{ logical_date.strftime('%d/%m/%Y') }}"},
        headers={"Content-Type": "application/x-www-form-urlencoded"},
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

    task_check_currency_date = PythonOperator(
        task_id="check_currency_date_task",
        python_callable=check_currency_date
    )

    task_should_send_email = ShortCircuitOperator(
        task_id="should_send_date_mismatch_email_task",
        python_callable=should_send_date_mismatch_email
    )

    task_send_mismatch_date_email = EmailOperator(
        task_id="send_date_mismatch_email_task",
        to="@gmail.com",
        subject="CBR currency date mismatch",
        html_content="""
                    <h3>Currency Date Mismatch</h3>
                    <p><b>Requested date:</b> 2026-07-06</p>
                    <p><b>Returned date:</b> 2026-07-04</p>
                    <p>The ETL pipeline continues execution.</p>
                    """
    )

    task_get_rates_task >> task_check_currency_date

    task_check_currency_date >> task_save_rates_to_minio

    task_check_currency_date >> task_should_send_email

    task_should_send_email >> task_send_mismatch_date_email
    

    task_save_rates_to_minio >> task_xml_to_parquet >> task_save_parquet_to_minio >> task_parquet_to_postgres 

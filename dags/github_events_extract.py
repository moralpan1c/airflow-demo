import requests
import pendulum

from datetime import timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.operators.trigger_dagrun import TriggerDagRunOperator


def extract_events(**context):

    response = requests.get(
        url="https://api.github.com/events",
        params={"per_page": 100},
        headers={
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2026-03-10"
        },
        timeout=30
    )

    response.raise_for_status()
    events = response.json()
    print(f"Получено событий: {len(events)}")
    file_name = f"github_events/{context['run_id']}.json"
    s3 = S3Hook(aws_conn_id="minio_conn")
    s3.load_bytes(
        bytes_data=response.content,
        key=file_name,
        bucket_name="raw-data",
        replace=True
    )
    print(f"Файл сохранён: {file_name}")
    return file_name


def check_file(ti):
    file_name = ti.xcom_pull(task_ids="extract_events")
    s3 = S3Hook(aws_conn_id="minio_conn")
    if not s3.check_for_key(
        key=file_name,
        bucket_name="raw-data"
    ):
        raise ValueError("Файл не найден в MinIO")
    print(f"Файл успешно проверен: {file_name}")


with DAG(
    dag_id="github_events_extract",
    start_date=pendulum.datetime(2026, 12, 18, tz="UTC"),
    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2)
    },
    tags=["github", "extract"]
) as dag:

    extract_task = PythonOperator(
        task_id="extract_events",
        python_callable=extract_events
    )

    check_task = PythonOperator(
        task_id="check_file",
        python_callable=check_file
    )

    trigger_transform = TriggerDagRunOperator(
        task_id="trigger_transform",
        trigger_dag_id="github_events_transform_load",
        conf={
            "file_name": "{{ ti.xcom_pull(task_ids='extract_events') }}"
        },
        wait_for_completion=False
    )
extract_task >> check_task >> trigger_transform


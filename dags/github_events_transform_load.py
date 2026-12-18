import json
import pendulum

from contextlib import closing
from datetime import timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook


def read_and_transform(dag_run):
    file_name = dag_run.conf["file_name"]
    s3 = S3Hook(aws_conn_id="minio_conn")
    raw_data = s3.read_key(
        key=file_name,
        bucket_name="raw-data"
    )
    events = json.loads(raw_data)
    rows = []
    for event in events:
        row = [
            event["id"],
            event["type"],
            event["actor"]["id"],
            event["actor"]["login"],
            event["repo"]["id"],
            event["repo"]["name"],
            event["created_at"]
        ]
        rows.append(row)
    print(f"Обработано событий: {len(rows)}")
    return rows

def load_to_postgres(ti):
    rows = ti.xcom_pull(task_ids="read_and_transform")
    pg = PostgresHook(postgres_conn_id="postgres_conn")
    sql = """
        INSERT INTO public.github_events (
            event_id,
            event_type,
            actor_id,
            actor_login,
            repo_id,
            repo_name,
            created_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (event_id) DO NOTHING;
    """
    with closing(pg.get_conn()) as conn:
        with conn:
            with conn.cursor() as cursor:
                cursor.executemany(sql, rows)

                print(f"Добавлено новых событий: {cursor.rowcount}")


def check_loaded_data(ti):
    rows = ti.xcom_pull(task_ids="read_and_transform")
    event_ids = list({row[0] for row in rows})
    pg = PostgresHook(postgres_conn_id="postgres_conn")
    result = pg.get_first(
        sql="""
            SELECT COUNT(*)
            FROM public.github_events
            WHERE event_id = ANY(%s);
        """,
        parameters=(event_ids,)
    )
    if result[0] != len(event_ids):
        raise ValueError("Не все события присутствуют в БД")
    print(f"Успешно проверено событий: {result[0]}")

with DAG(
    dag_id="github_events_transform_load",
    start_date=pendulum.datetime(2026, 12, 18, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2)
    },
    tags=["github", "transform", "load"]
) as dag:
    transform_task = PythonOperator(
        task_id="read_and_transform",
        python_callable=read_and_transform
    )
    load_task = PythonOperator(
        task_id="load_to_postgres",
        python_callable=load_to_postgres
    )
    check_task = PythonOperator(
        task_id="check_loaded_data",
        python_callable=check_loaded_data
    )
    transform_task >> load_task >> check_task
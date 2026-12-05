from functools import partial

from airflow.operators.empty import EmptyOperator  # type: ignore
from nexomart.common.layer_tasks import DEFAULT_ARGS, layer_task

from airflow import DAG

person = partial(layer_task, "person")

with DAG(
    dag_id="nexomart_person_seller_dag",
    default_args=DEFAULT_ARGS,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["spark", "nexomart", "person"],
) as dag:
    
    start = EmptyOperator(task_id="start")
    bronze = person("seller", "bronze")
    silver = person("seller", "silver")
    gold = person("seller", "gold", ["--reference-date", "{{ ds }}"])
    end = EmptyOperator(task_id="end")
    
    start.set_downstream(bronze)
    bronze.set_downstream(silver)
    silver.set_downstream(gold)
    gold.set_downstream(end)

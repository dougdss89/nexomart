from airflow.operators.empty import EmptyOperator  # type: ignore
from airflow.utils.task_group import TaskGroup # type: ignore
from nexomart.common.layer_tasks import DEFAULT_ARGS, layer_task
from functools import partial

from airflow import DAG

person = partial(layer_task, "person")

with DAG(
    dag_id="nexomart_person_region_dag",
    default_args=DEFAULT_ARGS,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["spark", "nexomart", "person"],
) as dag:
    
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    with TaskGroup("country_region", prefix_group_id=False) as country_region:
        country_bronze = person("country_region", "bronze")
        country_silver = person("country_region", "silver")
        
        country_bronze.set_downstream(country_silver)

    with TaskGroup("state_province", prefix_group_id=False) as state_province:
        state_bronze = person("state_province", "bronze")
        state_silver = person("state_province", "silver")
        
        state_bronze.set_downstream(state_silver)

    start.set_downstream([country_bronze, state_bronze])
    end.set_upstream([country_silver, state_silver])
    
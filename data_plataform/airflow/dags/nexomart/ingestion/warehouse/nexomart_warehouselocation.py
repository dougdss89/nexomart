from functools import partial

from airflow.operators.empty import EmptyOperator  # type: ignore
from airflow.utils.task_group import TaskGroup  # type: ignore
from nexomart.common.layer_tasks import DEFAULT_ARGS, layer_task

from airflow import DAG

warehouse = partial(layer_task, "warehouse")

with DAG(
    dag_id="nexomart_warehouse_warehouselocation_dag",
    default_args=DEFAULT_ARGS,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["spark", "nexomart", "warehouse"],
) as dag:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    with TaskGroup("warehouselocation", prefix_group_id=False) as warehouselocation:
        warehouselocation_bronze = warehouse("warehouselocation", "bronze")
        warehouselocation_silver = warehouse("warehouselocation", "silver")

        warehouselocation_bronze.set_downstream(warehouselocation_silver)

    start.set_downstream(warehouselocation_bronze)
    end.set_upstream(warehouselocation_silver)

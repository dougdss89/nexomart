from functools import partial

from airflow.operators.empty import EmptyOperator  # type: ignore
from airflow.utils.task_group import TaskGroup  # type: ignore
from nexomart.common.layer_tasks import DEFAULT_ARGS, layer_task

from airflow import DAG

warehouse = partial(layer_task, "warehouse")

with DAG(
    dag_id="nexomart_warehouse_transactionhistory_dag",
    default_args=DEFAULT_ARGS,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["spark", "nexomart", "warehouse"],
) as dag:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    with TaskGroup("transactionhistory", prefix_group_id=False) as transactionhistory:
        transactionhistory_bronze = warehouse("transactionhistory", "bronze")
        transactionhistory_silver = warehouse("transactionhistory", "silver")

        transactionhistory_bronze.set_downstream(transactionhistory_silver)

    start.set_downstream(transactionhistory_bronze)
    end.set_upstream(transactionhistory_silver)

from functools import partial

from airflow.operators.empty import EmptyOperator  # type: ignore
from airflow.utils.task_group import TaskGroup  # type: ignore
from nexomart.common.layer_tasks import DEFAULT_ARGS, layer_task

from airflow import DAG

marketing = partial(layer_task, "marketing")

with DAG(
    dag_id="nexomart_marketing_marketingadgroup_dag",
    default_args=DEFAULT_ARGS,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["spark", "nexomart", "marketing"],
) as dag:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    with TaskGroup("marketingadgroup", prefix_group_id=False) as marketingadgroup:
        marketingadgroup_bronze = marketing("marketingadgroup", "bronze")
        marketingadgroup_silver = marketing("marketingadgroup", "silver")

        marketingadgroup_bronze.set_downstream(marketingadgroup_silver)

    start.set_downstream(marketingadgroup_bronze)
    end.set_upstream(marketingadgroup_silver)

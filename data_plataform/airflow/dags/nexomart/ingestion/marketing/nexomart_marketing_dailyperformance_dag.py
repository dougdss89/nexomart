from functools import partial

from airflow.operators.empty import EmptyOperator  # type: ignore
from airflow.utils.task_group import TaskGroup  # type: ignore
from nexomart.common.layer_tasks import DEFAULT_ARGS, layer_task

from airflow import DAG

marketing = partial(layer_task, "marketing")

with DAG(
    dag_id="nexomart_marketing_dailyperformance_dag",
    default_args=DEFAULT_ARGS,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["spark", "nexomart", "marketing"],
) as dag:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    with TaskGroup("dailyperformance", prefix_group_id=False) as dailyperformance:
        dailyperformance_bronze = marketing("dailyperformance", "bronze")
        dailyperformance_silver = marketing("dailyperformance", "silver")

        dailyperformance_bronze.set_downstream(dailyperformance_silver)

    start.set_downstream(dailyperformance_bronze)
    end.set_upstream(dailyperformance_silver)

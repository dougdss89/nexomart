from functools import partial

from airflow.operators.empty import EmptyOperator  # type: ignore
from airflow.utils.task_group import TaskGroup  # type: ignore
from nexomart.common.layer_tasks import DEFAULT_ARGS, layer_task

from airflow import DAG

marketing = partial(layer_task, "marketing")

with DAG(
    dag_id="nexomart_marketing_advertise_channel_dag",
    default_args=DEFAULT_ARGS,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["spark", "nexomart", "marketing"],
) as dag:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    with TaskGroup("advertise", prefix_group_id=False) as advertise:
        advertise_bronze = marketing("advertise", "bronze")
        advertise_silver = marketing("advertise", "silver")

        advertise_bronze.set_downstream(advertise_silver)

    with TaskGroup("channel", prefix_group_id=False) as channel:
        channel_bronze = marketing("channel", "bronze")
        channel_silver = marketing("channel", "silver")

        channel_bronze.set_downstream(channel_silver)

    start.set_downstream([advertise_bronze, channel_bronze])
    end.set_upstream([advertise_silver, channel_silver])

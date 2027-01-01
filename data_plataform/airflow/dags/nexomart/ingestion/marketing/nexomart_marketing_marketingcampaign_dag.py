from functools import partial

from airflow.operators.empty import EmptyOperator  # type: ignore
from airflow.utils.task_group import TaskGroup  # type: ignore
from nexomart.common.layer_tasks import DEFAULT_ARGS, layer_task

from airflow import DAG

marketing = partial(layer_task, "marketing")

with DAG(
    dag_id="nexomart_marketing_marketingcampaign_dag",
    default_args=DEFAULT_ARGS,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["spark", "nexomart", "marketing"],
) as dag:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    with TaskGroup("marketingcampaign", prefix_group_id=False) as marketingcampaign:
        marketingcampaign_bronze = marketing("marketingcampaign", "bronze")
        marketingcampaign_silver = marketing("marketingcampaign", "silver")

        marketingcampaign_bronze.set_downstream(marketingcampaign_silver)

    start.set_downstream(marketingcampaign_bronze)
    end.set_upstream(marketingcampaign_silver)

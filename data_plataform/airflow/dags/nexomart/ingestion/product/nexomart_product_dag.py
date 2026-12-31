from functools import partial

from airflow.operators.empty import EmptyOperator  # type: ignore
from airflow.utils.task_group import TaskGroup  # type: ignore
from nexomart.common.layer_tasks import DEFAULT_ARGS, layer_task

from airflow import DAG

DAILYPERFCONF = {"spark.cores.max": "5"}

product = partial(layer_task, "product")

with DAG(
    dag_id="nexomart_product_product_dag",
    default_args=DEFAULT_ARGS,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["spark", "nexomart", "product"],
) as dag:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    with TaskGroup("product", prefix_group_id=False) as product_group:
        product_bronze = product(
            "product",
            "bronze",
            conf={
                **DAILYPERFCONF,
                "spark.executor.memory": "8g",
            },
        )
        product_silver = product(
            "product",
            "silver",
            ["--runtime-conf", "spark.sql.shuffle.partitions=64"],
            conf=DAILYPERFCONF,
        )

        product_bronze.set_downstream(product_silver)

    start.set_downstream(product_bronze)
    end.set_upstream(product_silver)

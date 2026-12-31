from functools import partial

from airflow.operators.empty import EmptyOperator  # type: ignore
from airflow.utils.task_group import TaskGroup  # type: ignore
from nexomart.common.layer_tasks import DEFAULT_ARGS, layer_task

from airflow import DAG

product = partial(layer_task, "product")

with DAG(
    dag_id="nexomart_product_product_embedding_dag",
    default_args=DEFAULT_ARGS,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["spark", "nexomart", "product"],
) as dag:
    
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    with TaskGroup("product_embedding", prefix_group_id=False) as product_embedding:
        product_embedding_bronze = product("product_embedding", "bronze")
        product_embedding_silver = product("product_embedding", "silver")

        product_embedding_bronze.set_downstream(product_embedding_silver)

    start.set_downstream([product_embedding_bronze, product_embedding_silver ])
    end.set_upstream(product_embedding_silver)

from functools import partial

from airflow.operators.empty import EmptyOperator  # type: ignore
from airflow.utils.task_group import TaskGroup  # type: ignore
from nexomart.common.layer_tasks import DEFAULT_ARGS, layer_task

from airflow import DAG

product = partial(layer_task, "product")

with DAG(
    dag_id="nexomart_product_productembedding_dag",
    default_args=DEFAULT_ARGS,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["spark", "nexomart", "product"],
) as dag:
    
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    with TaskGroup("productembedding", prefix_group_id=False) as productembedding:
        productembedding_bronze = product("productembedding", "bronze")
        productembedding_silver = product("productembedding", "silver")

        productembedding_bronze.set_downstream(productembedding_silver)

    start.set_downstream(productembedding_bronze)
    end.set_upstream(productembedding_silver)

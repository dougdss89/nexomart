from functools import partial

from airflow.operators.empty import EmptyOperator  # type: ignore
from airflow.utils.task_group import TaskGroup  # type: ignore
from nexomart.common.layer_tasks import DEFAULT_ARGS, layer_task

from airflow import DAG

product = partial(layer_task, "product")

with DAG(
    dag_id="nexomart_product_category_model_dag",
    default_args=DEFAULT_ARGS,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["spark", "nexomart", "product"],
) as dag:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    with TaskGroup("product_category", prefix_group_id=False) as product_category:
        product_category_bronze = product("product_category", "bronze")
        product_category_silver = product("product_category", "silver")

        product_category_bronze.set_downstream(product_category_silver)

    with TaskGroup("product_model", prefix_group_id=False) as product_model:
        product_model_bronze = product("product_model", "bronze")
        product_model_silver = product("product_model", "silver")

        product_model_bronze.set_downstream(product_model_silver)

    start.set_downstream([product_category_bronze, product_model_bronze])
    end.set_upstream([product_category_silver, product_model_silver])

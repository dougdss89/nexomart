from functools import partial

from airflow.operators.empty import EmptyOperator  # type: ignore
from airflow.utils.task_group import TaskGroup  # type: ignore
from nexomart.common.layer_tasks import DEFAULT_ARGS, layer_task

from airflow import DAG

product = partial(layer_task, "product")

with DAG(
    dag_id="nexomart_productcategory_model_dag",
    default_args=DEFAULT_ARGS,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["spark", "nexomart", "product"],
) as dag:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    with TaskGroup("productcategory", prefix_group_id=False) as productcategory:
        productcategory_bronze = product("productcategory", "bronze")
        productcategory_silver = product("productcategory", "silver")

        productcategory_bronze.set_downstream(productcategory_silver)

    with TaskGroup("productmodel", prefix_group_id=False) as productmodel:
        productmodel_bronze = product("productmodel", "bronze")
        productmodel_silver = product("productmodel", "silver")

        productmodel_bronze.set_downstream(productmodel_silver)

    start.set_downstream([productcategory_bronze, productmodel_bronze])
    end.set_upstream([productcategory_silver, productmodel_silver])

from functools import partial

from airflow.operators.empty import EmptyOperator  # type: ignore
from nexomart.common.layer_tasks import DEFAULT_ARGS, layer_task

from airflow import DAG

# One executor (5 cores, 12g) per table: three tables fit in the cluster at once, the fourth waits.
PRODUCT_CONF = {"spark.cores.max": "5"}

product = partial(layer_task, "product", conf=PRODUCT_CONF)

with DAG(
    dag_id="nexomart_product_dag",
    default_args=DEFAULT_ARGS,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["spark", "nexomart", "product"],
) as dag:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    bronze = [
        product(table, "bronze")
        for table in ("product", "productcategory", "productmodel", "productembedding")
    ]

    start.set_downstream(bronze)
    end.set_upstream(bronze)

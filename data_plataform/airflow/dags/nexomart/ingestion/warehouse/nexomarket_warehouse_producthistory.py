from functools import partial

from airflow.operators.empty import EmptyOperator  # type: ignore
from airflow.utils.task_group import TaskGroup  # type: ignore[import-not-found]
from nexomart.common.layer_tasks import DEFAULT_ARGS, layer_task

from airflow import DAG

warehouse = partial(layer_task, "warehouse")

# 3 workers x 5 cores x 12g: one executor fills a worker. cores.max in multiples of 5
# splits the cluster: productinventory gets 2 workers, transactiontype gets the third.
PRODUCTINVENTORY_CONF = {"spark.cores.max": "8"}
TRANSACTIONTYPE_CONF = {"spark.cores.max": "2"}

with DAG(
    dag_id="nexomart_warehouse_productinventory_dag",
    default_args={**DEFAULT_ARGS, "retries": 3},
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["spark", "nexomart", "warehouse"],
) as dag:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    # prefix_group_id=False keeps the task_ids (bronze_warehouse_productinventory...) so run history survives.
    with TaskGroup("productinventory", prefix_group_id=False) as productinventory:
        productinventory_bronze = warehouse(
            "productinventory",
            "bronze",
            ["--runtime-conf", "spark.sql.shuffle.partitions=64"],
            conf={
                **PRODUCTINVENTORY_CONF,
                "spark.executor.memory": "8g",
            },  # launch-time, goes to spark-submit
        )
        productinventory_silver = warehouse(
            "productinventory",
            "silver",
            conf=PRODUCTINVENTORY_CONF,
        )

        productinventory_bronze.set_downstream(productinventory_silver)

    with TaskGroup("transactiontype", prefix_group_id=False) as transactiontype:
        transactiontype_bronze = warehouse(
            "transactiontype",
            "bronze",
            conf=TRANSACTIONTYPE_CONF,
        )

        transactiontype_silver = warehouse(
            "transactiontype",
            "silver",
            conf=TRANSACTIONTYPE_CONF,
        )

        transactiontype_bronze.set_downstream(transactiontype_silver)

    gold = warehouse("productinventory", "gold", ["--reference-date", "{{ ds }}"])

    start.set_downstream([productinventory_bronze, transactiontype_bronze])
    end.set_upstream([productinventory_silver, transactiontype_silver])

from functools import partial

from airflow.operators.empty import EmptyOperator  # type: ignore
from airflow.utils.task_group import TaskGroup  # type: ignore[import-not-found]
from nexomart.common.layer_tasks import DEFAULT_ARGS, layer_task

from airflow import DAG

person = partial(layer_task, "person")

# 3 workers x 4 cores x 8g: one executor fills a worker. cores.max in multiples of 4
# splits the cluster: customer gets 2 workers, customer_email gets 1.
CUSTOMER_CONF = {"spark.cores.max": "8"}
EMAIL_CONF = {"spark.cores.max": "4"}

with DAG(
    dag_id="nexomart_person_customer_dag",
    default_args={**DEFAULT_ARGS, "retries": 3},
    schedule = None,
    catchup = False,
    max_active_runs=1,
    tags = ["spark", "nexomart", "person"]
) as dag:

    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    # prefix_group_id=False keeps the task_ids (bronze_person_customer...) so run history survives.
    with TaskGroup("customer", prefix_group_id=False) as customer:
        customer_bronze = person(
            "customer",
            "bronze",
            ["--runtime-conf", "spark.sql.shuffle.partitions=64"],

            conf={**CUSTOMER_CONF, 
                  "spark.executor.memory": "8g",},  # launch-time, goes to spark-submit
        )
        customer_silver = person("customer", 
                                 "silver",
                                 conf= CUSTOMER_CONF,)

        customer_bronze.set_downstream(customer_silver)

    with TaskGroup("customer_email", prefix_group_id=False) as customer_email:
        email_bronze = person("customer_email", 
                              "bronze", 
                              conf= EMAIL_CONF,)
        
        email_silver = person("customer_email", 
                              "silver", 
                              conf= EMAIL_CONF,)

        email_bronze.set_downstream(email_silver)

    gold = person("customer", "gold", ["--reference-date", "{{ ds }}"])

    start.set_downstream([customer, customer_email])
    gold.set_upstream([customer_silver, email_silver])
    gold.set_downstream(end)

from datetime import datetime, timedelta

from nexomart.common.spark_driver import SparkDriverSubmitOperator

DEFAULT_ARGS = {
    "owner": "data-engeneering",
    "depends_on_past": False,
    "start_date": datetime(2026, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

SPARK_SRC = "/dockervol/spark/src"


def layer_task(
    schema: str,
    table: str,
    layer: str,
    extra_args: list[str] | None = None,
    conf: dict[str, str] | None = None,
    application: str | None = None,
) -> SparkDriverSubmitOperator:
    """One spark-submit of one layer of <schema>.<table>, run in the spark-driver container.

    Follows the repo convention: entrypoint/<schema>/<schema>_<table>_app.py, task_id
    <layer>_<schema>_<table>. Pass application= for an entrypoint that breaks the convention."""

    return SparkDriverSubmitOperator(
        task_id=f"{layer}_{schema}_{table}",
        application=application or f"{SPARK_SRC}/entrypoint/{schema}/{schema}_{table}_app.py",
        application_args=["--layer", layer, *(extra_args or [])],
        env_vars={"PYTHONPATH": "/dockervol:/dockervol/configs"},
        conf=conf,
    )

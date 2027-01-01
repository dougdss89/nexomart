import argparse

from pyspark.sql import SparkSession

from spark.src.common.run_config import add_conf_argument, parse_conf
from spark.src.domains.warehouse.bronze.raw_transaction_history import ingestion_transaction_history_raw
from spark.src.domains.warehouse.silver.transaction_history import ingestion_warehouse_transaction_history_silver

LAYERS = ("bronze", "silver")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="warehouse.transactionhistory medallion layer runner"
    )
    parser.add_argument("--layer", choices=LAYERS, required=True)
    add_conf_argument(parser)
    args = parser.parse_args()
    runtime_conf = parse_conf(args.runtime_conf)

    spark = SparkSession.builder.appName(f"warehouse_transactionhistory_{args.layer}").getOrCreate()  # type: ignore
    for key, value in runtime_conf.items():
        spark.conf.set(key, value)

    try:
        if args.layer == "bronze":
            result = ingestion_transaction_history_raw(spark)

        else:
            result = ingestion_warehouse_transaction_history_silver(spark)

        print(f"[{args.layer}] {result}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()

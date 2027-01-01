import argparse

from pyspark.sql import SparkSession

from spark.src.common.run_config import add_conf_argument, parse_conf
from spark.src.domains.warehouse.bronze.raw_transaction_type import ingestion_transaction_type_raw
from spark.src.domains.warehouse.silver.transaction_type import ingestion_warehouse_transaction_type_silver

LAYERS = ("bronze", "silver")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="warehouse.transactiontype medallion layer runner"
    )
    parser.add_argument("--layer", choices=LAYERS, required=True)
    add_conf_argument(parser)
    args = parser.parse_args()
    runtime_conf = parse_conf(args.runtime_conf)

    spark = SparkSession.builder.appName(f"warehouse_transactiontype_{args.layer}").getOrCreate()  # type: ignore
    for key, value in runtime_conf.items():
        spark.conf.set(key, value)

    try:
        if args.layer == "bronze":
            result = ingestion_transaction_type_raw(spark)

        else:
            result = ingestion_warehouse_transaction_type_silver(spark)

        print(f"[{args.layer}] {result}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()

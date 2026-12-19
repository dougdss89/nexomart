import argparse

from pyspark.sql import SparkSession

from spark.src.common.run_config import add_conf_argument, parse_conf
from spark.src.domains.sales.bronze.raw_salesorder import ingestion_salesorder_raw
from spark.src.domains.sales.silver.country_region import ingestion_salesorder_silver

LAYERS = ("bronze", "silver", "gold")


def main() -> None:
    parser = argparse.ArgumentParser(description="sales.salesorder medallion layer runner")
    parser.add_argument("--layer", choices=LAYERS, required=True)
    parser.add_argument("--reference-date", default=None, help="YYYY-MM-DD, gold only")
    add_conf_argument(parser)
    args = parser.parse_args()
    runtime_conf = parse_conf(args.runtime_conf)

    spark = SparkSession.builder.appName(f"sales_salesorder_{args.layer}").getOrCreate()  # type: ignore
    for key, value in runtime_conf.items():
        spark.conf.set(key, value)

    try:
        if args.layer == "bronze":
            result = ingestion_salesorder_raw(spark)

        elif args.layer == "silver":
            result = ingestion_salesorder_silver(spark)

        else:
            result = None

        print(f"[{args.layer}] {result}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()

import argparse

from pyspark.sql import SparkSession

from spark.src.common.run_config import add_conf_argument, parse_conf
from spark.src.domains.humanresources.bronze.raw_hr_employee import (
    ingestion_humanresources_employee,
)
from spark.src.domains.humanresources.gold.employee import ingestion_hremployee_gold
from spark.src.domains.humanresources.silver.hr_employee import ingestion_hremployee_silver

LAYERS = ("bronze", "silver", "gold")


def main() -> None:
    parser = argparse.ArgumentParser(description="humanresources.hremployee medallion layer runner")
    parser.add_argument("--layer", choices=LAYERS, required=True)
    parser.add_argument("--reference-date", default=None, help="YYYY-MM-DD, gold only")
    add_conf_argument(parser)
    args = parser.parse_args()
    runtime_conf = parse_conf(args.runtime_conf)

    spark = SparkSession.builder.appName(f"human_resources_employee_{args.layer}").getOrCreate()  # type: ignore
    for key, value in runtime_conf.items():
        spark.conf.set(key, value)

    try:
        if args.layer == "bronze":
            result = ingestion_humanresources_employee(spark)

        elif args.layer == "silver":
            result = ingestion_hremployee_silver(spark)

        else:
            result = ingestion_hremployee_gold(spark, reference_date=args.reference_date)

        print(f"[{args.layer}] {result}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()

import argparse

from pyspark.sql import SparkSession

from spark.src.common.run_config import add_conf_argument, parse_conf
from spark.src.domains.humanresources.bronze.raw_hr_department import (
    ingestion_humanresources_department,
)
from spark.src.domains.humanresources.silver.hr_department import ingestion_hrdepartment_silver

LAYERS = ("bronze", "silver")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="humanresources.hrdepartment medallion layer runner"
    )
    parser.add_argument("--layer", choices=LAYERS, required=True)
    add_conf_argument(parser)
    args = parser.parse_args()
    runtime_conf = parse_conf(args.runtime_conf)

    spark = SparkSession.builder.appName(f"human_resources_department_{args.layer}").getOrCreate()  # type: ignore
    for key, value in runtime_conf.items():
        spark.conf.set(key, value)

    try:
        if args.layer == "bronze":
            result = ingestion_humanresources_department(spark)

        else:
            result = ingestion_hrdepartment_silver(spark)

        print(f"[{args.layer}] {result}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()

import argparse

from pyspark.sql import SparkSession

from spark.src.common.run_config import add_conf_argument, parse_conf
from spark.src.domains.product.bronze.raw_product_model import ingestion_product_model_raw
from spark.src.domains.product.silver.product_product import ingestion_product_product_silver

LAYERS = ("bronze", "silver")


def main() -> None:
    parser = argparse.ArgumentParser(description="product.productmodel medallion layer runner")
    parser.add_argument("--layer", choices=LAYERS, required=True)
    add_conf_argument(parser)
    args = parser.parse_args()
    runtime_conf = parse_conf(args.runtime_conf)

    spark = SparkSession.builder.appName(f"product_productmodel_{args.layer}").getOrCreate()  # type: ignore
    for key, value in runtime_conf.items():
        spark.conf.set(key, value)

    try:
        if args.layer == "bronze":
            result = ingestion_product_model_raw(spark)

        elif args.layer == "silver":
            result = ingestion_product_product_silver(spark)
            
        print(f"[{args.layer}] {result}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()



if __name__ == "__main__":
    main()

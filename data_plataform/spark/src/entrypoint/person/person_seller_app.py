import argparse

from pyspark.sql import SparkSession

from spark.src.domains.person.bronze.raw_seller import ingestion_seller_raw
from spark.src.domains.person.silver.seller import ingestion_seller_silver
from spark.src.domains.person.gold.seller import ingestion_seller_gold
from spark.src.common.run_config import add_conf_argument, parse_conf

LAYERS = ("bronze", "silver", "gold")

def main() -> None:
    
    parser = argparse.ArgumentParser(description="person.seller medallion layer runner")
    parser.add_argument("--layer", choices=LAYERS, required=True)
    parser.add_argument("--reference-date", default=None, help="YYYY-MM-DD, gold only")
    add_conf_argument(parser)
    args = parser.parse_args()
    runtime_conf = parse_conf(args.runtime_conf)
    
    spark = SparkSession.builder.appName(f"person_seller_{args.layer}").getOrCreate() # type: ignore
    for key, value in runtime_conf.items():
        spark.conf.set(key, value)
    
    try:
       
        if args.layer == "bronze":
            result = ingestion_seller_raw(spark)
            
        elif args.layer == "silver":
            result = ingestion_seller_silver(spark)
            
        else:
            result = ingestion_seller_gold(spark, reference_date=args.reference_date)
            
        print(f"[{args.layer}] {result}")
    
    finally:
        spark.stop()
        
        
if __name__ == "__main__":
    main()
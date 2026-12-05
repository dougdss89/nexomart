import argparse

from pyspark.sql import SparkSession

from spark.src.domains.person.bronze.raw_state_province import ingestion_state_province_raw
from spark.src.domains.person.silver.state_province import ingestion_state_province_silver

LAYERS = ("bronze", "silver", "gold")

def main() -> None:
    
    parser = argparse.ArgumentParser(description="person.state_province medallion layer runner")
    parser.add_argument("--layer", choices=LAYERS, required=True)
    parser.add_argument("--reference-date", default=None, help="YYYY-MM-DD, gold only")
    args = parser.parse_args()
    
    spark = SparkSession.builder.appName(f"person_state_province_{args.layer}").getOrCreate() # type: ignore
    
    try:
       
        if args.layer == "bronze":
            result = ingestion_state_province_raw(spark)
            
        elif args.layer == "silver":
            result = ingestion_state_province_silver(spark)
            
        else:
            result = None
            
        print(f"[{args.layer}] {result}")
    
    finally:
        spark.stop()
        
        
if __name__ == "__main__":
    main()
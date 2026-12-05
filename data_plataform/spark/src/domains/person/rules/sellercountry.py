from itertools import chain

import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from spark.src.common.transformer import BaseTransformer

#the seeder writes the address country in Portuguese; countryregion uses English names.

COUNTRY_ALIASES = {"brasil": "brazil"}

class SellerCountryTransformer(BaseTransformer):
    
    """ Adds country_name, country_code and country_region 
        from contryregion, by country_id
    """
    
    def __init__(
        self,
        countries: DataFrame,
        key: str = "country_id",
        address_country_col: str = "address_country",
    ):
        
        self._countries = countries
        self._key = key
        self._address_country = address_country_col
        
    def transform(self, df: DataFrame) -> DataFrame:
        
        countries = F.broadcast(
            self._countries.select(
                self._key,
                "country_name",
                "country_code",
                F.col("countryregion").alias("country_region"),
            )
        )
        
        out = df.join(countries, on=self._key, how= "left")
        
        aliases = F.create_map(*[F.lit(x) for x in chain(*COUNTRY_ALIASES.items())])
        declared = F.coalesce(aliases[F.col(self._address_country)], F.col(self._address_country))
        
        return out.withColumn(
            "country_address_mismatch",
            F.when(
                declared.isNotNull() & F.col("country_name").isNotNull(),
                declared != F.col("country_name"),
            ),
        )
    
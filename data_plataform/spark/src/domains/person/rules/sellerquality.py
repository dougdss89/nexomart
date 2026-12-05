import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from spark.src.common.transformer import BaseTransformer


class SellerQualityTransformer(BaseTransformer):
    """Data-quality flags, so dirty rows are visible instead of silently trusted.

    bank_data_valid: agency is 3-5 digits, account is digits-digit, bank_code is 3 digits.
    document_type_mismatch: business needs 14 digits (CNPJ), individual 11 (CPF); null when the
    type or the document is missing. Check digits are not validated.
    support_email_valid: one @ and a domain with a TLD.
    dq_issue_count / has_dq_issue summarise the three."""
    

    def __init__(
        self,
        agency_col: str = "bank_account_agency",
        account_col: str = "bank_account_account_number",
        bank_code_col: str = "bank_account_bank_code",
        type_col: str = "information_sellertype",
        document_col: str = "social_number",
        email_col: str = "information_support_email",
    ):
        
        self._agency = agency_col
        self._account = account_col
        self._bank_code = bank_code_col
        self._type = type_col
        self._document = document_col
        self._email = email_col

    
    def transform(self, df: DataFrame) -> DataFrame:
        bank_valid = F.coalesce(
            F.col(self._agency).rlike(r"^[0-9]{3,5}$")
            & F.col(self._account).rlike(r"^[0-9]+-[0-9]$")
            & F.col(self._bank_code).rlike(r"^[0-9]{3}$"),
            F.lit(False),
        )
        
        digits = F.length(F.regexp_replace(F.col(self._document), r"\D", ""))
        expected = F.when(F.col(self._type) == "business", 14).when(
            F.col(self._type) == "individual", 11
        )
        
        doc_mismatch = F.when(
            expected.isNotNull() & F.col(self._document).isNotNull(), digits != expected
        )

        email_valid = F.coalesce(
            F.col(self._email).rlike(r"(?i)^[^@\s]+@[^@\s]+\.[a-z]{2,}$"), F.lit(False)
        )

        df = df.withColumns(
            {
                "bank_data_valid": bank_valid,
                "document_type_mismatch": doc_mismatch,
                "support_email_valid": email_valid,
            }
        )
        
        issues = (
            (~F.col("bank_data_valid")).cast("int")
            + F.coalesce(F.col("document_type_mismatch"), F.lit(False)).cast("int")
            + (~F.col("support_email_valid")).cast("int")
        )
        
        return df.withColumns(
            {
                "dq_issue_count": issues,
                "has_dq_issue": issues > 0
            }
        )
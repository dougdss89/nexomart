import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame

from spark.src.common.transformer import BaseTransformer


def _digit(cpf: str, position: int) -> Column:
    return F.expr(f"try_cast(substring({cpf}, {position}, 1) as int)")


class EmployeeQualityTransformer(BaseTransformer):
    """Data-quality flags, so dirty rows are visible instead of silently trusted.

    cpf_valid: nationalidnumber has 11 digits, not all equal, with correct check digits.
    email_valid: one @ and a domain with a TLD.
    loginid_email_mismatch: the part of the email before the @ differs from loginid.
    enddate_before_hire: terminated before being hired.
    scd_inconsistent: a closed history row marked current, or an open one marked not current.
    salary_invalid: missing or not positive.
    dq_issue_count / has_dq_issue summarise them."""

    def __init__(
        self,
        cpf_col: str = "nationalidnumber",
        email_col: str = "email",
        login_col: str = "loginid",
        hire_col: str = "hire_date",
        end_col: str = "enddate",
        scd_end_col: str = "effective_enddate",
        current_col: str = "is_current",
        salary_col: str = "current_salary",
    ):
        self._cpf = cpf_col
        self._email = email_col
        self._login = login_col
        self._hire = hire_col
        self._end = end_col
        self._scd_end = scd_end_col
        self._current = current_col
        self._salary = salary_col

    def transform(self, df: DataFrame) -> DataFrame:
        digits_col = F.regexp_replace(F.col(self._cpf), r"\D", "")
        df = df.withColumn("_cpf_digits", digits_col)

        first = sum(_digit("_cpf_digits", i + 1) * (10 - i) for i in range(9))
        second = sum(_digit("_cpf_digits", i + 1) * (11 - i) for i in range(10))
        cpf_valid = F.coalesce(
            (F.length("_cpf_digits") == 11)
            & ~F.col("_cpf_digits").rlike(r"^(\d)\1{10}$")
            & (((first * 10) % 11) % 10 == _digit("_cpf_digits", 10))
            & (((second * 10) % 11) % 10 == _digit("_cpf_digits", 11)),
            F.lit(False),
        )

        email = F.col(self._email)
        email_valid = F.coalesce(email.rlike(r"(?i)^[^@\s]+@[^@\s]+\.[a-z]{2,}$"), F.lit(False))
        login_mismatch = F.when(
            email.isNotNull() & F.col(self._login).isNotNull(),
            F.lower(F.split(email, "@").getItem(0)) != F.lower(F.col(self._login)),
        )

        hire, end = F.col(self._hire).cast("date"), F.col(self._end).cast("date")
        scd_end, current = F.col(self._scd_end), F.col(self._current)

        df = df.withColumns(
            {
                "cpf_valid": cpf_valid,
                "email_valid": email_valid,
                "loginid_email_mismatch": login_mismatch,
                "enddate_before_hire": F.when(hire.isNotNull() & end.isNotNull(), end < hire),
                "scd_inconsistent": F.when(
                    current.isNotNull(),
                    (scd_end.isNotNull() & current) | (scd_end.isNull() & ~current),
                ),
                "salary_invalid": F.coalesce(F.col(self._salary).cast("double") <= 0, F.lit(True)),
            }
        ).drop("_cpf_digits")

        def flag(name: str) -> Column:
            return F.coalesce(F.col(name), F.lit(False)).cast("int")

        issues = (
            (~F.col("cpf_valid")).cast("int")
            + (~F.col("email_valid")).cast("int")
            + flag("loginid_email_mismatch")
            + flag("enddate_before_hire")
            + flag("scd_inconsistent")
            + flag("salary_invalid")
        )

        return df.withColumns({"dq_issue_count": issues, "has_dq_issue": issues > 0})

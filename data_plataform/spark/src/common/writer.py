from abc import ABC, abstractmethod
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark.src.common.delta import (
    create_clustered_delta,
    qualified_table_name,
    resolved_table_name,
    write_delta,
)
from spark.src.common.logger import get_logger
from spark.src.common.run_config import session_conf
from spark.src.common.table_validator import TableValidator


class TableWriter(ABC):
    """One concrete subclass per storage format. Writes the row as-is."""

    @abstractmethod
    def write(
        self,
        spark: SparkSession,
        df: DataFrame,
        layer: str,
        schema: str,
        table: str,
        partition_column: str | None = None,
    ) -> Any:
        raise NotImplementedError


class DeltaTableWriter(TableWriter):
    """Persists to spark_catalog.<project>_<layer>.<schema>_<table>, append-only."""

    def __init__(
        self,
        project: str = "nexomart",
        mode: str = "append",
        options: dict[str, str] | None = None,
        spark_conf: dict[str, str] | None = None,
        partition_column: str | None = None,
    ):
        self._project = project
        self._options: dict[str, Any] = options or {}
        self._spark_conf = spark_conf or {}
        self._mode = mode
        self._partition = partition_column

    def write(
        self,
        spark: SparkSession,
        df: DataFrame,
        layer: str,
        schema: str,
        table: str,
        partition_column: str | None = None,
    ) -> Any:
        full_table = qualified_table_name(self._project, layer, schema, table)

        partition_column = partition_column or self._partition

        if partition_column is None:
            raise ValueError("DeltaTableWriter needs partition_column")

        with session_conf(spark, self._spark_conf):
            write_delta(
                spark, df, full_table, partition_column, mode=self._mode, options=self._options
            )

        return {"status": "success", "table": f"{full_table}"}


class DeltaMergeWriter(TableWriter):
    """Upsert via MERGE. Creates the (empty) table on the first run, then merges.
    schema_evolution lets batches add or omit columns (JSON-driven schemas change per batch)."""

    def __init__(
        self,
        merge_keys: list[str],
        validator: TableValidator,
        project: str = "nexomart",
        cluster_by: list[str] | None = None,
        schema_evolution: bool = True,
        options: dict[str, str] | None = None,
        spark_conf: dict[str, str] | None = None,
        partition_column: str | None = None,
    ):
        self._merge_keys = merge_keys
        self._validator = validator
        self._project = project
        self._cluster = cluster_by
        self._schema_evolution = schema_evolution
        self._options: dict[str, Any] = options or {}
        self._spark_conf = spark_conf or {}
        self._partition = partition_column

    def write(self, spark, df, layer, schema, table, partition_column=None) -> Any:
        with session_conf(spark, self._spark_conf):
            self._validator.validate(
                spark, self._project, layer, schema, table, df, self._merge_keys
            )

            full_table = qualified_table_name(self._project, layer, schema, table)
            target_table = resolved_table_name(self._project, layer, schema, table)
            partition_column = partition_column or self._partition

            # First run: create the empty table through the same helper the append writer uses.
            if not spark.catalog.tableExists(target_table):
                if self._cluster:
                    create_clustered_delta(spark, df, full_table, self._cluster)
                else:
                    if partition_column is None:
                        raise ValueError("partition_column is required when cluster_by is not set")
                    write_delta(spark, df.limit(0), full_table, partition_column, mode="append")

            for key, value in self._options.items():
                spark.conf.set(key, value)

            condition = " AND ".join(f"t.{k} = s.{k}" for k in self._merge_keys)
            merge = (
                DeltaTable.forName(spark, target_table.removeprefix("spark_catalog."))
                .alias("t")
                .merge(df.alias("s"), condition)
            )

            if self._schema_evolution:
                merge = merge.withSchemaEvolution()

            merge.whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

        return {"status": "success", "table": target_table}


class DeltaMergeHistory(DeltaMergeWriter):
    """SCD type 2 upsert via MERGE: a change in a tracked column closes the current row
    (is_current=false, valid_to=<change time>) and inserts a new current one, so the table keeps
    every version of a key instead of overwriting it.

    - track_columns: the columns whose change creates a new version (hashed into hash_column).
      Pass them explicitly: audit/metadata columns that change on every run would version every
      row on every batch.
    - effective_column: source column holding when the change happened (becomes valid_from). If
      None, the write time is used.
    - The source needs one row per merge key per batch (NoduplicateMergeKeysValidator).
    - schema_evolution (default True): source columns missing from the target are added to it
      before the MERGE (old versions get NULL). Only track_columns create versions, so a new column
      has to be listed there to version future changes. With False, source columns the target
      lacks are dropped from the insert and the target schema stays as created.
    - surrogate_key_column (default None, off): name of a BIGINT column that identifies one version
      of a key, `xxhash64(<merge keys cast to string>, unix_micros(valid_from))`. It is
      deterministic, so a fact can compute the same value without reading the dimension. Two
      versions of a key with the same valid_from get the same value. Turning it on for an existing
      table adds the column with NULL on the old rows (schema_evolution); they are not backfilled.
    - valid_to is NULL while the row is current, so "as of" queries use
      `valid_from <= ts AND (valid_to IS NULL OR valid_to > ts)`.
    """

    _MATCH_PREFIX = "__mk_"
    _CURRENT_PREFIX = "__cur_"

    def __init__(
        self,
        merge_keys: list[str],
        track_columns: list[str],
        validator: TableValidator,
        project: str = "nexomart",
        cluster_by: list[str] | None = None,
        options: dict[str, str] | None = None,
        spark_conf: dict[str, str] | None = None,
        partition_column: str | None = None,
        schema_evolution: bool = True,
        effective_column: str | None = None,
        valid_from_column: str = "valid_from",
        valid_to_column: str = "valid_to",
        is_current_column: str = "is_current",
        hash_column: str = "row_hash",
        surrogate_key_column: str | None = None,
    ):
        if not track_columns:
            raise ValueError("DeltaMergeHistory needs track_columns")

        super().__init__(
            merge_keys=merge_keys,
            validator=validator,
            project=project,
            cluster_by=cluster_by,
            schema_evolution=schema_evolution,
            options=options,
            spark_conf=spark_conf,
            partition_column=partition_column,
        )
        self._track_columns = track_columns
        self._effective_column = effective_column
        self._valid_from = valid_from_column
        self._valid_to = valid_to_column
        self._is_current = is_current_column
        self._hash = hash_column
        self._surrogate_key = surrogate_key_column

    def _with_history_columns(self, df: DataFrame) -> DataFrame:
        # Null-safe: a NULL and the text "NULL" must not hash the same.
        parts = [
            F.coalesce(F.col(c).cast("string"), F.lit("\x00null")) for c in self._track_columns
        ]
        changed_at = (
            F.col(self._effective_column) if self._effective_column else F.current_timestamp()
        )

        df = df.withColumns(
            {
                self._hash: F.sha2(F.concat_ws("\x1f", *parts), 256),
                self._valid_from: changed_at.cast("timestamp"),
                self._valid_to: F.lit(None).cast("timestamp"),
                self._is_current: F.lit(True),
            }
        )

        if self._surrogate_key:
            # Keys as strings and valid_from as epoch micros: the value does not depend on the
            # key's integer width or on the session time zone, so a fact can recompute it.
            df = df.withColumn(
                self._surrogate_key,
                F.xxhash64(
                    *[F.col(k).cast("string") for k in self._merge_keys],
                    F.unix_micros(F.col(self._valid_from)),
                ),
            )

        return df

    @staticmethod
    def _add_missing_columns(spark: SparkSession, versioned: DataFrame, target_table: str) -> None:
        """MERGE with explicit actions does not evolve the schema, so the columns the batch brings
        and the target lacks are added up front."""
        existing = {c.lower() for c in spark.table(target_table).columns}
        missing = [f for f in versioned.schema.fields if f.name.lower() not in existing]

        if missing:
            columns = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in missing)
            spark.sql(f"ALTER TABLE {target_table} ADD COLUMNS ({columns})")

    def _stage(self, spark: SparkSession, versioned: DataFrame, target_table: str) -> DataFrame:
        """Every source row once with its real key (matches the current row: closes it if changed,
        inserts it if new), plus a second copy of the changed rows with a NULL key (never
        matches: inserts the new version)."""
        keys = self._merge_keys

        current = spark.table(target_table).where(F.col(self._is_current))
        current = current.select(
            *[F.col(k).alias(f"{self._CURRENT_PREFIX}{k}") for k in keys],
            F.col(self._hash).alias(f"{self._CURRENT_PREFIX}hash"),
        )

        on = " AND ".join(f"v.{k} = c.{self._CURRENT_PREFIX}{k}" for k in keys)
        changed = (
            versioned.alias("v")
            .join(current.alias("c"), F.expr(on), "inner")
            .where(F.expr(f"v.{self._hash} <> c.{self._CURRENT_PREFIX}hash"))
            .select("v.*")
        )

        def with_match_keys(d: DataFrame, null_keys: bool) -> DataFrame:
            return d.select(
                *[
                    (F.lit(None).cast(d.schema[k].dataType) if null_keys else F.col(k)).alias(
                        f"{self._MATCH_PREFIX}{k}"
                    )
                    for k in keys
                ],
                "*",
            )

        return with_match_keys(versioned, null_keys=False).unionByName(
            with_match_keys(changed, null_keys=True)
        )

    def write(self, spark, df, layer, schema, table, partition_column=None) -> Any:
        with session_conf(spark, self._spark_conf):
            self._validator.validate(
                spark, self._project, layer, schema, table, df, self._merge_keys
            )

            full_table = qualified_table_name(self._project, layer, schema, table)
            target_table = resolved_table_name(self._project, layer, schema, table)
            partition_column = partition_column or self._partition

            versioned = self._with_history_columns(df)

            if not spark.catalog.tableExists(target_table):
                if self._cluster:
                    create_clustered_delta(spark, versioned.limit(0), full_table, self._cluster)
                else:
                    if partition_column is None:
                        raise ValueError("partition_column is required when cluster_by is not set")
                    write_delta(
                        spark, versioned.limit(0), full_table, partition_column, mode="append"
                    )

            for key, value in self._options.items():
                spark.conf.set(key, value)

            if self._schema_evolution:
                self._add_missing_columns(spark, versioned, target_table)
                insert_columns = versioned.columns
            else:
                target_columns = set(spark.table(target_table).columns)
                insert_columns = [c for c in versioned.columns if c in target_columns]

            staged = self._stage(spark, versioned, target_table)
            condition = (
                " AND ".join(f"t.{k} = s.{self._MATCH_PREFIX}{k}" for k in self._merge_keys)
                + f" AND t.{self._is_current} = true"
            )

            (
                DeltaTable.forName(spark, target_table.removeprefix("spark_catalog."))
                .alias("t")
                .merge(staged.alias("s"), condition)
                .whenMatchedUpdate(
                    condition=f"t.{self._hash} <> s.{self._hash}",
                    set={self._is_current: "false", self._valid_to: f"s.{self._valid_from}"},
                )
                .whenNotMatchedInsert(values={c: f"s.{c}" for c in insert_columns})
                .execute()
            )

        return {"status": "success", "table": target_table}


class LoggingWriter(TableWriter):
    """Decorator: adds a logging layer around any TableWriter, without changing it."""

    def __init__(self, writer: TableWriter):
        self._writer = writer
        self._logger = get_logger(self.__class__.__name__)

    def write(
        self,
        spark: SparkSession,
        df: DataFrame,
        layer: str,
        schema: str,
        table: str,
        partition_column: str | None = None,
    ) -> Any:
        self._logger.info(f"Writing {layer}.{schema}.{table} via {type(self._writer).__name__}")

        try:
            result = self._writer.write(
                spark=spark,
                df=df,
                layer=layer,
                schema=schema,
                table=table,
                partition_column=partition_column,
            )

        except Exception:
            self._logger.exception(f"Failed to write {layer}.{schema}.{table}")
            raise

        self._logger.info(f"Finished writing {layer}.{schema}.{table}")

        return result

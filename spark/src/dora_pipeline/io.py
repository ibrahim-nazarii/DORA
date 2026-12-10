"""Lectures (logs bruts filtrés par partition, référentiels, Parquet) et écritures (Parquet, TSV)."""
from collections import namedtuple
from typing import Dict, Optional

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from dora_pipeline.config import REFERENCE_TABLES, PipelineConfig
from dora_pipeline.schemas import (
    CORRUPT_RECORD_COLUMN,
    EXPECTED_HEADER,
    RAW_LOG_SCHEMA,
    REFERENCE_SCHEMAS,
)

HEADER_PREFIX = "event_id,"

# files : fichiers lus ; partition_dates : jours trouvés ; nonconforming : fichier -> en-têtes trouvés.
HeaderReport = namedtuple("HeaderReport", "files partition_dates nonconforming")


def date_range_filter(column: Column, start: Optional[str], end: Optional[str]) -> Optional[Column]:
    """Condition start <= column <= end (bornes optionnelles, dates ISO comparées en texte)."""
    conditions = []
    if start:
        conditions.append(column >= F.lit(start))
    if end:
        conditions.append(column <= F.lit(end))
    if not conditions:
        return None
    condition = conditions[0]
    for extra in conditions[1:]:
        condition = condition & extra
    return condition


def _keep_dates(df: DataFrame, column: str, config: PipelineConfig) -> DataFrame:
    condition = date_range_filter(F.col(column), config.start_date, config.end_date)
    return df if condition is None else df.filter(condition)


def _with_partition_date(df: DataFrame) -> DataFrame:
    """Date de la partition year=/month=/day= ; le filtre dessus devient un PartitionFilter."""
    return df.withColumn("partition_date", F.concat_ws("-", "year", "month", "day"))


def read_raw_logs(spark: SparkSession, config: PipelineConfig) -> DataFrame:
    """Logs bruts en STRING (mode PERMISSIVE), limités aux partitions de la période demandée."""
    raw = (
        spark.read
        .option("header", True)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_RECORD_COLUMN)
        .schema(RAW_LOG_SCHEMA)
        .csv(config.raw_logs_path)
    )
    return _keep_dates(_with_partition_date(raw), "partition_date", config).withColumn(
        "source_file", F.input_file_name()
    )


def inspect_raw_headers(spark: SparkSession, config: PipelineConfig) -> HeaderReport:
    """Compare l'en-tête de chaque fichier de la période à l'en-tête attendu (lecture texte)."""
    lines = _keep_dates(_with_partition_date(spark.read.text(config.raw_logs_path)), "partition_date", config)
    per_file = (
        lines.withColumn("source_file", F.input_file_name())
        .groupBy("source_file", "partition_date")
        .agg(F.collect_set(F.when(F.col("value").startswith(HEADER_PREFIX), F.col("value"))).alias("headers"))
        .collect()
    )
    nonconforming = {
        row.source_file: sorted(row.headers) for row in per_file if row.headers != [EXPECTED_HEADER]
    }
    return HeaderReport(
        files=sorted(row.source_file for row in per_file),
        partition_dates=sorted({row.partition_date for row in per_file}),
        nonconforming=nonconforming,
    )


def read_references(spark: SparkSession, config: PipelineConfig) -> Dict[str, DataFrame]:
    """Référentiels CSV typés ; enforceSchema=false fait échouer la lecture si l'en-tête dérive."""
    return {
        name: spark.read
        .option("header", True)
        .option("enforceSchema", False)
        .option("mode", "FAILFAST")
        .schema(REFERENCE_SCHEMAS[name])
        .csv(config.reference_path(name))
        for name in REFERENCE_TABLES
    }


def read_parquet(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.parquet(path)


def write_partitioned(df: DataFrame, path: str, partition_column: str = "event_date") -> None:
    """Un fichier par partition ; seules les partitions présentes sont remplacées (dynamic overwrite)."""
    (
        df.repartition(partition_column)
        .write.mode("overwrite")
        .partitionBy(partition_column)
        .parquet(path)
    )


def write_single_parquet(df: DataFrame, path: str) -> None:
    """Petit jeu non partitionné : un seul fichier, remplacé à chaque exécution."""
    df.coalesce(1).write.mode("overwrite").parquet(path)


def write_single_json(df: DataFrame, path: str) -> None:
    """JSON lisible : un fichier, champs NULL conservés pour que toutes les clés apparaissent."""
    df.coalesce(1).write.mode("overwrite").option("ignoreNullFields", False).json(path)


def _tsv_field(name: str) -> Column:
    """Valeur texte sans tabulation ni retour ligne ; NULL devient une chaîne vide."""
    as_text = F.coalesce(F.col(f"`{name}`").cast("string"), F.lit(""))
    return F.regexp_replace(as_text, "[\\t\\r\\n]", " ")


def write_tsv(df: DataFrame, path: str) -> None:
    """Export TSV pour ImportTsv : séparateur tabulation, sans en-tête ni guillemets, un fichier."""
    line = F.concat_ws("\t", *[_tsv_field(name) for name in df.columns])
    df.select(line.alias("value")).coalesce(1).write.mode("overwrite").text(path)

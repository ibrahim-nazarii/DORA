"""Point d'entrée spark-submit du pipeline DORA (TP08).

Exemple :
    spark-submit --py-files spark/dist/dora_pipeline.zip spark/jobs/dora_pipeline_job.py \
        --base-path /user/hadoop/datalake --start-date 2026-01-15 --end-date 2026-01-15

Codes de sortie : 0 = SUCCESS, 2 = FAILED_QUALITY (trop de rejets), 1 = FAILED (exception).
"""
import argparse
import re
import sys
from datetime import date

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dora_pipeline import audit, hbase_export, incidents, io, metrics, quality, transforms
from dora_pipeline.config import (
    APP_NAME,
    STATUS_FAILED_QUALITY,
    STATUS_SUCCESS,
    PipelineConfig,
    new_run_id,
    spark_conf,
)

EXIT_CODES = {STATUS_SUCCESS: 0, STATUS_FAILED_QUALITY: 2}
RUN_ID_PATTERN = re.compile(r"^[A-Za-z0-9_.-]+$")


# --------------------------------------------------------------------------- arguments


def _iso_date(value: str) -> str:
    try:
        return date.fromisoformat(value).isoformat()
    except ValueError:
        raise argparse.ArgumentTypeError(f"date attendue au format YYYY-MM-DD : {value!r}")


def _fraction(value: str) -> float:
    number = float(value)
    if not 0.0 <= number <= 1.0:
        raise argparse.ArgumentTypeError(f"valeur attendue entre 0 et 1 : {value}")
    return number


def _positive_int(value: str) -> int:
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError(f"entier strictement positif attendu : {value}")
    return number


def _run_id(value: str) -> str:
    if not RUN_ID_PATTERN.match(value):
        raise argparse.ArgumentTypeError(f"run_id invalide (lettres, chiffres, _ . - uniquement) : {value!r}")
    return value


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Pipeline Spark DORA : qualité, indicateurs, incidents, audit")
    parser.add_argument("--base-path", required=True, help="Racine du Data Lake (ex. /user/hadoop/datalake)")
    parser.add_argument("--start-date", type=_iso_date, help="Premier jour traité (inclus), YYYY-MM-DD")
    parser.add_argument("--end-date", type=_iso_date, help="Dernier jour traité (inclus), YYYY-MM-DD")
    parser.add_argument("--run-id", type=_run_id, help="Identifiant du run (défaut : run_YYYYMMDDTHHMMSSZ)")
    parser.add_argument("--shuffle-partitions", type=_positive_int, default=8)
    parser.add_argument("--incident-min-events", type=_positive_int, default=10)
    parser.add_argument("--incident-error-rate", type=_fraction, default=0.25)
    parser.add_argument("--incident-breach-rate", type=_fraction, default=0.60)
    parser.add_argument("--recent-days", type=_positive_int, default=7)
    parser.add_argument("--max-reject-ratio", type=_fraction, default=0.05)
    args = parser.parse_args(argv)
    if args.start_date and args.end_date and args.start_date > args.end_date:
        parser.error("--start-date doit précéder --end-date")
    return args


def config_from_args(args: argparse.Namespace) -> PipelineConfig:
    return PipelineConfig(
        base_path=args.base_path,
        run_id=args.run_id or new_run_id(),
        start_date=args.start_date,
        end_date=args.end_date,
        shuffle_partitions=args.shuffle_partitions,
        incident_min_events=args.incident_min_events,
        incident_error_rate=args.incident_error_rate,
        incident_breach_rate=args.incident_breach_rate,
        recent_days=args.recent_days,
        max_reject_ratio=args.max_reject_ratio,
    )


def build_spark_session(config: PipelineConfig) -> SparkSession:
    builder = SparkSession.builder.appName(APP_NAME)
    for key, value in spark_conf(config.shuffle_partitions).items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# --------------------------------------------------------------------------- étapes


def _ensure_headers(headers: io.HeaderReport, config: PipelineConfig) -> None:
    if not headers.files:
        raise ValueError(
            f"aucune partition brute trouvée sous {config.raw_logs_path} "
            f"pour la période {config.start_date} -> {config.end_date}"
        )
    if headers.nonconforming:
        details = "; ".join(f"{path} : {found}" for path, found in sorted(headers.nonconforming.items()))
        raise ValueError(f"schema drift : en-tête inattendu dans {len(headers.nonconforming)} fichier(s) : {details}")


def _validated_events(spark: SparkSession, config: PipelineConfig, lookups: transforms.Lookups) -> DataFrame:
    raw = io.read_raw_logs(spark, config)
    return quality.validate(transforms.enrich_events(quality.type_columns(raw), lookups))


def _quality_gate(spark: SparkSession, config: PipelineConfig, validated: DataFrame,
                  headers: io.HeaderReport, report: audit.RunReport) -> bool:
    """Écrit rejets et contrôles qualité ; vrai si le taux de rejet permet de continuer."""
    stats = quality.collect_stats(validated)
    report.stats = stats
    if stats.input_rows == 0:
        raise ValueError("aucune ligne de log dans la période demandée")
    if stats.rejected_rows:
        rejects_path = config.audit_run_path("rejects")
        io.write_single_parquet(quality.rejects_output(validated), rejects_path)
        report.output_paths["rejects"] = rejects_path
    checks_path = config.audit_run_path("quality_checks")
    checks = quality.build_quality_checks(stats, headers, config)
    io.write_single_parquet(quality.quality_checks_frame(spark, checks), checks_path)
    report.output_paths["quality_checks"] = checks_path
    return quality.reject_ratio(stats) <= config.max_reject_ratio


def _run_dates(events: DataFrame, config: PipelineConfig) -> DataFrame:
    """Événements des jours traités par ce run (filtre de partition sur event_date)."""
    condition = io.date_range_filter(F.col("event_date"), config.start_date, config.end_date)
    return events if condition is None else events.filter(condition)


def _write_analytics(spark: SparkSession, config: PipelineConfig, lookups: transforms.Lookups,
                     budgets: DataFrame, report: audit.RunReport) -> None:
    """Indicateurs, incidents et exports HBase relus depuis processed/events (toutes dates)."""
    events = io.read_parquet(spark, config.processed_path("events"))
    incidents_df, flagged = incidents.build_incidents(events, lookups.apps, config)
    flagged.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        incidents_path = config.processed_path("incidents")
        io.write_single_parquet(incidents_df, incidents_path)
        report.output_paths["incidents"] = incidents_path
        saved_incidents = io.read_parquet(spark, incidents_path)
        report.incident_count = saved_incidents.count()

        run_events = _run_dates(events, config)
        daily_outputs = {
            "app_daily_metrics": metrics.build_app_daily_metrics(run_events, config.run_id),
            "team_daily_metrics": metrics.build_team_daily_metrics(run_events, flagged, budgets, config.run_id),
        }
        for name, df in daily_outputs.items():
            io.write_partitioned(df, config.processed_path(name))
            report.output_paths[name] = config.processed_path(name)

        deployments_path = config.processed_path("deployment_metrics")
        io.write_single_parquet(
            metrics.build_deployment_metrics(events, lookups.deployments, config.run_id), deployments_path
        )
        report.output_paths["deployment_metrics"] = deployments_path

        for name, export in hbase_export.build_exports(events, saved_incidents, flagged, config).items():
            io.write_tsv(export, config.hbase_export_path(name))
            report.output_paths[f"hbase_export/{name}"] = config.hbase_export_path(name)
    finally:
        flagged.unpersist()


def _process(spark: SparkSession, config: PipelineConfig, report: audit.RunReport) -> str:
    refs = io.read_references(spark, config)
    lookups = transforms.prepare_lookups(refs)
    headers = io.inspect_raw_headers(spark, config)
    report.input_files = headers.files
    report.input_partition_count = len(headers.partition_dates)
    _ensure_headers(headers, config)

    validated = _validated_events(spark, config, lookups).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        if not _quality_gate(spark, config, validated, headers, report):
            return STATUS_FAILED_QUALITY
        events_path = config.processed_path("events")
        valid = validated.filter(~quality.is_rejected())
        io.write_partitioned(transforms.events_output(valid, config.run_id), events_path)
        report.output_paths["events"] = events_path
    finally:
        validated.unpersist()

    _write_analytics(spark, config, lookups, refs["team_budgets"], report)
    return STATUS_SUCCESS


def run_pipeline(spark: SparkSession, config: PipelineConfig) -> str:
    """Exécute le pipeline et écrit le résumé d'audit ; en cas d'exception, résumé FAILED puis relance."""
    report = audit.RunReport(config)
    try:
        status = _process(spark, config, report)
        report.finish(status)
        audit.write_run_summary(spark, report)
    except Exception as error:
        audit.record_failure(spark, report, error)
        raise
    print(audit.format_summary(report))
    return status


def main(argv=None) -> int:
    config = config_from_args(parse_args(argv))
    spark = build_spark_session(config)
    try:
        status = run_pipeline(spark, config)
    finally:
        spark.stop()
    return EXIT_CODES[status]


if __name__ == "__main__":
    sys.exit(main())

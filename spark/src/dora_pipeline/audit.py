"""Résumé d'exécution : accumulé pendant le run, écrit en Parquet et JSON, affiché en français."""
import traceback
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession

from dora_pipeline.config import STATUS_FAILED, PipelineConfig
from dora_pipeline.io import write_single_json, write_single_parquet
from dora_pipeline.quality import QualityStats
from dora_pipeline.schemas import RUN_SUMMARY_SCHEMA

ERROR_MESSAGE_MAX_LENGTH = 4000


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass
class RunReport:
    """Faits collectés au fil de l'exécution ; les champs inconnus restent NULL en cas d'échec."""

    config: PipelineConfig
    started_at: datetime = field(default_factory=utc_now)
    status: str = "RUNNING"
    error_message: Optional[str] = None
    ended_at: Optional[datetime] = None
    input_files: List[str] = field(default_factory=list)
    input_partition_count: Optional[int] = None
    stats: Optional[QualityStats] = None
    incident_count: Optional[int] = None
    output_paths: Dict[str, str] = field(default_factory=dict)

    def finish(self, status: str, error: Optional[BaseException] = None) -> None:
        self.status = status
        self.ended_at = utc_now()
        if error is not None:
            detail = "".join(traceback.format_exception_only(type(error), error)).strip()
            self.error_message = detail[:ERROR_MESSAGE_MAX_LENGTH]

    @property
    def duration_seconds(self) -> Optional[float]:
        return (self.ended_at - self.started_at).total_seconds() if self.ended_at else None


def summary_frame(spark: SparkSession, report: RunReport) -> DataFrame:
    """Une ligne au schéma RUN_SUMMARY_SCHEMA (contexte Spark/YARN inclus)."""
    sc = spark.sparkContext
    config, stats = report.config, report.stats
    row = (
        config.run_id,
        report.status,
        report.error_message,
        sc.applicationId,
        spark.version,
        sc.master,
        sc.getConf().get("spark.submit.deployMode", "client"),
        sc.sparkUser(),
        config.base_path,
        config.start_date,
        config.end_date,
        config.to_json(),
        report.started_at,
        report.ended_at,
        report.duration_seconds,
        report.input_partition_count,
        report.input_files,
        stats.input_rows if stats else None,
        stats.valid_rows if stats else None,
        stats.rejected_rows if stats else None,
        stats.flagged_rows if stats else None,
        stats.reject_counts if stats else None,
        stats.flag_counts if stats else None,
        report.incident_count,
        report.output_paths,
    )
    return spark.createDataFrame([row], RUN_SUMMARY_SCHEMA)


def write_run_summary(spark: SparkSession, report: RunReport) -> None:
    """audit/runs (Parquet, run_id porté par le dossier de partition) et audit/runs_json."""
    config = report.config
    report.output_paths["runs"] = config.audit_run_path("runs")
    report.output_paths["runs_json"] = config.audit_run_path("runs_json")
    summary = summary_frame(spark, report)
    write_single_parquet(summary.drop("run_id"), config.audit_run_path("runs"))
    write_single_json(summary, config.audit_run_path("runs_json"))


def record_failure(spark: SparkSession, report: RunReport, error: BaseException) -> None:
    """Best effort : l'écriture du résumé FAILED ne doit pas masquer l'erreur d'origine."""
    report.finish(STATUS_FAILED, error)
    try:
        write_run_summary(spark, report)
    except Exception as audit_error:  # noqa: BLE001 - on journalise et on laisse remonter l'erreur initiale
        print(f"[audit] Impossible d'écrire le résumé d'échec : {audit_error}")
    print(format_summary(report))


def format_summary(report: RunReport) -> str:
    """Résumé lisible pour la sortie standard du driver."""
    config, stats = report.config, report.stats
    period = f"{config.start_date or 'début'} -> {config.end_date or 'fin'}"
    lines = [
        f"===== Résumé d'exécution {config.run_id} =====",
        f"Statut                 : {report.status}",
        f"Période demandée       : {period}",
        f"Partitions lues        : {report.input_partition_count}",
    ]
    if report.error_message:
        lines.append(f"Erreur                 : {report.error_message}")
    if stats:
        ratio = stats.rejected_rows / stats.input_rows if stats.input_rows else 0.0
        lines += [
            f"Lignes lues            : {stats.input_rows}",
            f"Lignes valides         : {stats.valid_rows}",
            f"Lignes rejetées        : {stats.rejected_rows} ({ratio:.2%})",
            f"Lignes signalées       : {stats.flagged_rows}",
        ]
        lines += [f"  rejet {name:<28}: {count}" for name, count in stats.reject_counts.items() if count]
        lines += [f"  signal {name:<27}: {count}" for name, count in stats.flag_counts.items() if count]
    if report.incident_count is not None:
        lines.append(f"Incidents détectés     : {report.incident_count}")
    if report.duration_seconds is not None:
        lines.append(f"Durée                  : {report.duration_seconds:.1f} s")
    if report.output_paths:
        lines.append("Sorties                :")
        lines += [f"  {name} -> {path}" for name, path in sorted(report.output_paths.items())]
    return "\n".join(lines)

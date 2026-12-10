"""Détection d'incidents : fenêtres horaires prod signalées puis fusion des heures consécutives."""
from typing import Tuple

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from dora_pipeline.config import PipelineConfig
from dora_pipeline.metrics import count_if

ONE_HOUR_SECONDS = 3600
TRIGGER_ERROR = "ERROR_RATE"
TRIGGER_BREACH = "SLA_BREACH"


def hourly_windows(events: DataFrame) -> DataFrame:
    """Indicateurs par (application, jour, heure) sur l'environnement prod."""
    windows = (
        events.filter(F.col("environment") == "prod")
        .groupBy("app_id", "owner_team_id", "environment", "event_date", "event_hour")
        .agg(
            F.count(F.lit(1)).alias("event_count"),
            count_if(F.col("is_error_5xx")).alias("error_5xx_count"),
            count_if(F.col("is_sla_breach_calc")).alias("sla_breach_count"),
        )
    )
    window_start = F.to_timestamp(
        F.concat(F.col("event_date"), F.lit(" "), F.lpad(F.col("event_hour").cast("string"), 2, "0"),
                 F.lit(":00:00")),
        "yyyy-MM-dd HH:mm:ss",
    )
    return (
        windows.withColumn("error_5xx_rate", F.col("error_5xx_count") / F.col("event_count"))
        .withColumn("sla_breach_rate", F.col("sla_breach_count") / F.col("event_count"))
        .withColumn("window_start", window_start)
    )


def flag_windows(windows: DataFrame, config: PipelineConfig) -> DataFrame:
    """Fenêtre signalée : assez d'événements ET (taux 5xx OU taux de dépassement SLA >= seuil)."""
    error_hit = F.col("error_5xx_rate") >= F.lit(config.incident_error_rate)
    breach_hit = F.col("sla_breach_rate") >= F.lit(config.incident_breach_rate)
    trigger = (
        F.when(error_hit & breach_hit, F.lit(f"{TRIGGER_ERROR}+{TRIGGER_BREACH}"))
        .when(error_hit, F.lit(TRIGGER_ERROR))
        .otherwise(F.lit(TRIGGER_BREACH))
    )
    enough_events = F.col("event_count") >= F.lit(config.incident_min_events)
    return windows.filter(enough_events & (error_hit | breach_hit)).withColumn("trigger", trigger)


def _islands(flagged: DataFrame) -> DataFrame:
    """Gaps-and-islands : une nouvelle île commence dès que l'écart avec la fenêtre précédente != 1 h."""
    by_app = Window.partitionBy("app_id").orderBy("window_start")
    gap = F.col("window_start").cast("long") - F.lag("window_start").over(by_app).cast("long")
    running = by_app.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    return (
        flagged.withColumn("_new_island", F.when(gap == ONE_HOUR_SECONDS, 0).otherwise(1))
        .withColumn("_island", F.sum("_new_island").over(running))
    )


def merge_incidents(flagged: DataFrame, apps: DataFrame, config: PipelineConfig) -> DataFrame:
    """Un incident par suite d'heures signalées consécutives d'une application (minuit inclus)."""
    has_error = F.max(F.col("trigger").contains(TRIGGER_ERROR))
    has_breach = F.max(F.col("trigger").contains(TRIGGER_BREACH))
    merged = _islands(flagged).groupBy("app_id", "_island").agg(
        F.min("window_start").alias("start_ts"),
        F.max("window_start").alias("_last_window"),
        F.count(F.lit(1)).cast("int").alias("window_count"),
        F.sum("event_count").alias("event_count"),
        F.sum("error_5xx_count").alias("error_5xx_count"),
        F.max("error_5xx_rate").alias("max_error_5xx_rate"),
        F.sum("sla_breach_count").alias("sla_breach_count"),
        F.max("sla_breach_rate").alias("max_sla_breach_rate"),
        F.when(has_error & has_breach, "MIXED").when(has_error, TRIGGER_ERROR)
        .otherwise(TRIGGER_BREACH).alias("trigger_type"),
    )
    app_attributes = apps.select("app_id", "app_name", "owner_team_id", "criticality", "rto_minutes")
    duration = F.col("window_count") * F.lit(60)
    rto_breached = duration > F.col("rto_minutes")
    severity = (
        F.when((F.col("criticality") == "critical") | rto_breached, "P1")
        .when(F.col("criticality") == "high", "P2")
        .otherwise("P3")
    )
    incident_date = F.date_format("start_ts", "yyyy-MM-dd")
    return merged.join(F.broadcast(app_attributes), "app_id", "left").select(
        F.concat(F.col("app_id"), F.lit("#"), F.date_format("start_ts", "yyyyMMddHH")).alias("incident_id"),
        "app_id", "app_name", "owner_team_id", "criticality", "start_ts",
        (F.col("_last_window") + F.expr("INTERVAL 1 HOUR")).alias("end_ts"),
        duration.alias("duration_minutes"),
        "window_count", "event_count", "error_5xx_count", "max_error_5xx_rate",
        "sla_breach_count", "max_sla_breach_rate", "trigger_type",
        severity.alias("severity"),
        "rto_minutes",
        rto_breached.alias("rto_breached"),
        F.lit("DETECTED").alias("status"),
        incident_date.alias("incident_date"),
        F.concat(F.lit(f"{config.processed_path('events')}/event_date="), incident_date).alias("evidence_path"),
        F.lit(config.run_id).alias("detected_run_id"),
    )


def build_incidents(events: DataFrame, apps: DataFrame, config: PipelineConfig) -> Tuple[DataFrame, DataFrame]:
    """Retourne (incidents, fenêtres signalées) ; les fenêtres servent aussi aux indicateurs d'équipe."""
    flagged = flag_windows(hourly_windows(events), config)
    return merge_incidents(flagged, apps, config), flagged

"""Exports TSV pour ImportTsv ; le nom de chaque colonne est la colonne HBase cible, dans l'ordre."""
from collections import OrderedDict
from datetime import date, timedelta
from typing import Dict

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from dora_pipeline.config import PipelineConfig
from dora_pipeline.metrics import PERCENTILE_ACCURACY, count_if

ROW_KEY = "HBASE_ROW_KEY"
TS_KEY = "HBASE_TS_KEY"
REVERSE_TS_BASE = 9999999999


def _iso(name: str) -> Column:
    return F.date_format(name, "yyyy-MM-dd'T'HH:mm:ss")


def _rate(name: str) -> Column:
    """Taux arrondi à 4 décimales, en notation décimale indépendante de la locale."""
    return F.round(F.col(name), 4).cast("decimal(12,4)")


def _partition_path(config: PipelineConfig, dataset: str) -> Column:
    return F.concat(F.lit(f"{config.processed_path(dataset)}/event_date="), F.col("event_date"))


def latest_event_date(events: DataFrame) -> str:
    return events.agg(F.max("event_date")).first()[0]


def recent_start_date(events: DataFrame, recent_days: int) -> str:
    """Premier jour de la fenêtre récente, relative à la dernière date des données (pas à l'horloge)."""
    last = date.fromisoformat(latest_event_date(events))
    return (last - timedelta(days=recent_days - 1)).isoformat()


def incidents_export(incidents: DataFrame) -> DataFrame:
    return incidents.select(
        F.col("incident_id").alias(ROW_KEY),
        F.col("app_id").alias("info:app_id"),
        F.col("app_name").alias("info:app_name"),
        F.col("owner_team_id").alias("info:team_id"),
        F.col("criticality").alias("info:criticality"),
        _iso("start_ts").alias("info:start_ts"),
        _iso("end_ts").alias("info:end_ts"),
        F.col("duration_minutes").alias("info:duration_minutes"),
        F.col("window_count").alias("info:window_count"),
        F.col("event_count").alias("info:event_count"),
        F.col("error_5xx_count").alias("info:error_5xx_count"),
        _rate("max_error_5xx_rate").alias("info:max_error_5xx_rate"),
        _rate("max_sla_breach_rate").alias("info:max_sla_breach_rate"),
        F.col("rto_minutes").alias("info:rto_minutes"),
        F.col("rto_breached").alias("info:rto_breached"),
        F.col("status").alias("state:status"),
        F.col("severity").alias("state:severity"),
        F.col("trigger_type").alias("state:trigger_type"),
        F.col("evidence_path").alias("links:evidence_path"),
        F.col("detected_run_id").alias("links:detected_run_id"),
    )


def _last_incident_ids(app_days: DataFrame, incidents: DataFrame) -> DataFrame:
    """Dernier incident (start_ts le plus récent) commencé avant la fin de chaque journée."""
    candidates = incidents.select(
        F.col("app_id").alias("_incident_app_id"), "incident_id", "start_ts"
    )
    matched = app_days.join(
        F.broadcast(candidates),
        (F.col("app_id") == F.col("_incident_app_id")) & (F.col("start_ts") <= F.col("_day_end")),
        "inner",
    )
    return matched.groupBy("app_id", "event_date").agg(
        F.max(F.struct("start_ts", "incident_id"))["incident_id"].alias("last_incident_id")
    )


def app_status_export(events: DataFrame, incidents: DataFrame, flagged_windows: DataFrame,
                      since: str, config: PipelineConfig) -> DataFrame:
    """Statut prod d'une application par jour récent ; HBASE_TS_KEY = fin de journée (versions HBase)."""
    recent = F.col("event_date") >= F.lit(since)
    daily = (
        events.filter((F.col("environment") == "prod") & recent)
        .groupBy("app_id", "event_date")
        .agg(
            F.count(F.lit(1)).alias("event_count"),
            (count_if(F.col("is_error_5xx")) / F.count(F.lit(1))).alias("error_5xx_rate"),
            (count_if(F.col("is_sla_breach_calc")) / F.count(F.lit(1))).alias("sla_breach_rate"),
            F.percentile_approx("response_time_ms", 0.95, PERCENTILE_ACCURACY).alias("p95_response_time_ms"),
        )
        .withColumn("_day_end", F.to_timestamp(F.concat(F.col("event_date"), F.lit(" 23:59:59"))))
    )
    windows = (
        flagged_windows.filter(recent)
        .groupBy("app_id", "event_date")
        .agg(F.count(F.lit(1)).alias("incident_window_count"))
    )
    window_count = F.coalesce(F.col("incident_window_count"), F.lit(0))
    return (
        daily.join(windows, ["app_id", "event_date"], "left")
        .join(_last_incident_ids(daily, incidents), ["app_id", "event_date"], "left")
        .select(
            F.col("app_id").alias(ROW_KEY),
            (F.unix_timestamp("_day_end") * 1000).alias(TS_KEY),
            F.when(window_count > 0, "DEGRADED").otherwise("OK").alias("state:status"),
            F.col("event_date").alias("state:day"),
            F.col("event_count").alias("state:event_count"),
            _rate("error_5xx_rate").alias("state:error_5xx_rate"),
            _rate("sla_breach_rate").alias("state:sla_breach_rate"),
            F.col("p95_response_time_ms").alias("state:p95_response_time_ms"),
            window_count.alias("state:incident_window_count"),
            _partition_path(config, "app_daily_metrics").alias("links:metrics_path"),
            F.coalesce(F.col("last_incident_id"), F.lit("")).alias("links:last_incident_id"),
        )
    )


def error_requests_export(events: DataFrame, config: PipelineConfig) -> DataFrame:
    """Requêtes en erreur serveur ; sel = 2 premiers caractères hexadécimaux du md5 du request_id."""
    salt = F.substring(F.md5(F.col("request_id")), 1, 2)
    return events.filter(F.col("status_code") >= 500).select(
        F.concat(salt, F.lit("#"), F.col("request_id")).alias(ROW_KEY),
        F.col("request_id").alias("r:request_id"),
        F.col("app_id").alias("r:app_id"),
        _iso("event_ts").alias("r:event_ts"),
        F.col("status_code").alias("r:status_code"),
        F.col("error_code").alias("r:error_code"),
        F.col("severity").alias("r:severity"),
        F.col("response_time_ms").alias("r:response_time_ms"),
        F.col("endpoint").alias("r:endpoint"),
        F.col("environment").alias("r:environment"),
        F.col("owner_team_id").alias("r:team_id"),
        F.col("trace_id").alias("r:trace_id"),
        F.col("event_id").alias("l:event_id"),
        _partition_path(config, "events").alias("l:hdfs_partition_path"),
    )


def sla_breaches_recent_export(events: DataFrame, since: str, config: PipelineConfig) -> DataFrame:
    """Dépassements SLA prod récents ; timestamp inversé pour lire les plus récents en premier."""
    reverse_ts = F.lpad((F.lit(REVERSE_TS_BASE) - F.unix_timestamp("event_ts")).cast("string"), 10, "0")
    selected = events.filter(
        (F.col("environment") == "prod") & F.col("is_sla_breach_calc") & (F.col("event_date") >= F.lit(since))
    )
    return selected.select(
        F.concat_ws("#", F.col("app_id"), reverse_ts, F.col("event_id")).alias(ROW_KEY),
        _iso("event_ts").alias("b:event_ts"),
        F.col("request_id").alias("b:request_id"),
        F.col("response_time_ms").alias("b:response_time_ms"),
        F.col("sla_ms").alias("b:sla_ms"),
        F.col("sla_overshoot_ms").alias("b:sla_overshoot_ms"),
        F.col("status_code").alias("b:status_code"),
        F.col("endpoint").alias("b:endpoint"),
        F.col("severity").alias("b:severity"),
        _partition_path(config, "events").alias("l:hdfs_partition_path"),
    )


def build_exports(events: DataFrame, incidents: DataFrame, flagged_windows: DataFrame,
                  config: PipelineConfig) -> Dict[str, DataFrame]:
    """Les 4 jeux TSV, calculés sur tous les événements traités (nom de table HBase -> DataFrame)."""
    since = recent_start_date(events, config.recent_days)
    return OrderedDict([
        ("incidents", incidents_export(incidents)),
        ("app_status", app_status_export(events, incidents, flagged_windows, since, config)),
        ("error_requests", error_requests_export(events, config)),
        ("sla_breaches_recent", sla_breaches_recent_export(events, since, config)),
    ])

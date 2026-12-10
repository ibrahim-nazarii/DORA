"""Enrichissement des logs par les référentiels (jointures broadcast) et colonnes dérivées."""
from collections import namedtuple
from typing import Dict

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from dora_pipeline.schemas import TIMESTAMP_FORMAT

# apps : application + SLA + équipe propriétaire ; services et deployments : clés de contrôle.
Lookups = namedtuple("Lookups", "apps services deployments")

EVENT_COLUMNS = [
    "event_id", "event_ts", "event_hour", "app_id", "team_id", "owner_team_id", "service_name",
    "environment", "region", "endpoint", "event_type", "severity", "status_code", "status_class",
    "response_time_ms", "bytes_in", "bytes_out", "request_id", "trace_id", "session_id",
    "user_type", "channel", "dependency", "deployment_id", "build_version", "host", "pod_name",
    "retry_count", "error_code", "is_sla_breach", "message",
    "app_name", "criticality", "runtime", "tier", "primary_region", "is_primary_region",
    "team_name", "team_domain", "team_location", "service_audience",
    "sla_ms", "availability_target", "rto_minutes", "rpo_minutes", "deployment_strategy",
    "deployed_at",
    "is_error_4xx", "is_error_5xx", "is_sla_breach_calc", "sla_overshoot_ms", "latency_bucket",
    "dq_flags", "dq_flag_count",
]


def prepare_lookups(refs: Dict[str, DataFrame]) -> Lookups:
    """Référentiels prêts à joindre, dédoublonnés sur leur clé (aucune multiplication de lignes)."""
    teams = refs["teams"].dropDuplicates(["team_id"]).select(
        F.col("team_id").alias("owner_team_id"),
        "team_name",
        F.col("domain").alias("team_domain"),
        F.col("location").alias("team_location"),
    )
    apps = (
        refs["applications"].dropDuplicates(["app_id"])
        .withColumnRenamed("team_id", "owner_team_id")
        .join(refs["sla_contracts"].dropDuplicates(["app_id"]), "app_id", "left")
        .join(teams, "owner_team_id", "left")
        .withColumn("_app_found", F.lit(True))
    )
    services = refs["services"].dropDuplicates(["app_id", "service_name", "endpoint"]).select(
        "app_id", "service_name", "endpoint",
        F.col("audience").alias("service_audience"),
        F.lit(True).alias("_service_found"),
    )
    deployments = refs["deployments"].dropDuplicates(["deployment_id"]).select(
        "deployment_id",
        F.col("app_id").alias("deployment_app_id"),
        F.col("build_version").alias("deployment_build_version"),
        F.to_timestamp("deployed_at", TIMESTAMP_FORMAT).alias("deployed_at"),
        F.col("strategy").alias("deployment_strategy"),
        F.lit(True).alias("_deployment_found"),
    )
    return Lookups(apps=apps, services=services, deployments=deployments)


def enrich_events(typed: DataFrame, lookups: Lookups) -> DataFrame:
    """Jointures gauches broadcast (référentiels de quelques dizaines de lignes) puis dérivations."""
    joined = (
        typed
        .join(F.broadcast(lookups.apps), "app_id", "left")
        .join(F.broadcast(lookups.services), ["app_id", "service_name", "endpoint"], "left")
        .join(F.broadcast(lookups.deployments), "deployment_id", "left")
    )
    return add_derived_columns(joined)


def _status_class(status: str):
    code = F.col(status)
    return (
        F.when(code.between(200, 299), "2xx")
        .when(code.between(300, 399), "3xx")
        .when(code.between(400, 499), "4xx")
        .when(code.between(500, 599), "5xx")
        .otherwise("other")
    )


def _latency_bucket():
    rt, sla = F.col("response_time_ms"), F.col("sla_ms")
    return (
        F.when(rt.isNull() | sla.isNull(), F.lit(None))
        .when(rt <= sla, "within_sla")
        .when(rt <= sla * 2, "up_to_2x_sla")
        .otherwise("over_2x_sla")
    )


def add_derived_columns(df: DataFrame) -> DataFrame:
    """Indicateurs par événement ; is_sla_breach_calc est recalculé depuis le référentiel SLA."""
    rt, sla, status = F.col("response_time_ms"), F.col("sla_ms"), F.col("status_code")
    return (
        df.withColumn("status_class", _status_class("status_code"))
        .withColumn("is_primary_region", F.col("region") == F.col("primary_region"))
        .withColumn("is_error_4xx", status.between(400, 499))
        .withColumn("is_error_5xx", status >= 500)
        .withColumn("is_sla_breach_calc", rt > sla)
        .withColumn("sla_overshoot_ms", F.when(sla.isNotNull(), F.greatest(rt - sla, F.lit(0))))
        .withColumn("latency_bucket", _latency_bucket())
    )


def events_output(valid: DataFrame, run_id: str) -> DataFrame:
    """Colonnes de processed/events dans l'ordre du contrat ; event_date (partition) en dernier."""
    return valid.select(
        *EVENT_COLUMNS,
        F.lit(run_id).alias("run_id"),
        F.current_timestamp().alias("processed_at"),
        "event_date",
    )

"""Indicateurs : application/jour, équipe/jour (avec budget) et par déploiement."""
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

PERCENTILE_ACCURACY = 10000


def count_if(condition: Column) -> Column:
    """Nombre de lignes où la condition est vraie (bigint, NULL compté comme faux)."""
    return F.count(F.when(condition, 1))


def _rate(numerator: str, denominator: str = "event_count") -> Column:
    return F.col(numerator) / F.col(denominator)


def build_app_daily_metrics(events: DataFrame, run_id: str) -> DataFrame:
    """Une ligne par jour, application et environnement ; taux en fraction 0..1."""
    attributes = ["app_name", "owner_team_id", "criticality", "tier", "availability_target", "sla_ms"]
    daily = events.groupBy("event_date", "app_id", "environment", *attributes).agg(
        F.count(F.lit(1)).alias("event_count"),
        count_if(F.col("status_code") < 400).alias("success_count"),
        count_if(F.col("is_error_4xx")).alias("error_4xx_count"),
        count_if(F.col("is_error_5xx")).alias("error_5xx_count"),
        count_if(F.col("is_sla_breach_calc")).alias("sla_breach_count"),
        F.avg("response_time_ms").alias("avg_response_time_ms"),
        F.percentile_approx("response_time_ms", [0.5, 0.95, 0.99], PERCENTILE_ACCURACY).alias("_pct"),
        F.max("response_time_ms").alias("max_response_time_ms"),
        F.avg("retry_count").alias("avg_retry_count"),
        F.sum("bytes_in").alias("total_bytes_in"),
        F.sum("bytes_out").alias("total_bytes_out"),
        count_if(F.col("dq_flag_count") > 0).alias("dq_flagged_count"),
    )
    availability = F.lit(100.0) * (F.lit(1.0) - _rate("error_5xx_count"))
    return daily.select(
        "app_id", "app_name", "owner_team_id", "criticality", "tier", "environment",
        "event_count", "success_count", "error_4xx_count", "error_5xx_count",
        _rate("error_4xx_count").alias("error_4xx_rate"),
        _rate("error_5xx_count").alias("error_5xx_rate"),
        availability.alias("availability_pct"),
        "availability_target",
        (availability >= F.col("availability_target")).alias("availability_target_met"),
        "sla_ms", "sla_breach_count",
        _rate("sla_breach_count").alias("sla_breach_rate"),
        "avg_response_time_ms",
        F.col("_pct")[0].alias("p50_response_time_ms"),
        F.col("_pct")[1].alias("p95_response_time_ms"),
        F.col("_pct")[2].alias("p99_response_time_ms"),
        "max_response_time_ms", "avg_retry_count", "total_bytes_in", "total_bytes_out",
        "dq_flagged_count",
        F.lit(run_id).alias("run_id"),
        "event_date",
    )


def _with_budget(team_daily: DataFrame, budgets: DataFrame) -> DataFrame:
    """Budget de l'équipe : celui de l'année de l'événement s'il existe, sinon le plus récent.

    Le référentiel ne contient que 2026 : les jours de décembre 2025 reçoivent le budget 2026
    avec budget_year_mismatch = true. Le choix d'une seule ligne évite de multiplier les lignes
    si plusieurs années de budget sont livrées un jour.
    """
    event_year = F.year(F.to_date("event_date"))
    best_first = Window.partitionBy("event_date", "team_id", "environment").orderBy(
        (F.col("budget_year") == event_year).desc_nulls_last(),
        F.col("budget_year").desc_nulls_last(),
    )
    return (
        team_daily.join(F.broadcast(budgets.drop("budget_domain")), "team_id", "left")
        .withColumn("_budget_rank", F.row_number().over(best_first))
        .filter(F.col("_budget_rank") == 1)
        .withColumn("budget_year_mismatch", F.col("budget_year") != event_year)
    )


def build_team_daily_metrics(events: DataFrame, flagged_windows: DataFrame, budgets: DataFrame,
                             run_id: str) -> DataFrame:
    """Une ligne par jour, équipe propriétaire (référentiel) et environnement."""
    daily = events.groupBy(
        "event_date", F.col("owner_team_id").alias("team_id"), "team_name", "team_domain", "environment"
    ).agg(
        F.countDistinct("app_id").alias("app_count"),
        F.count(F.lit(1)).alias("event_count"),
        count_if(F.col("is_error_5xx")).alias("error_5xx_count"),
        count_if(F.col("is_sla_breach_calc")).alias("sla_breach_count"),
        F.avg("response_time_ms").alias("avg_response_time_ms"),
        F.percentile_approx("response_time_ms", 0.95, PERCENTILE_ACCURACY).alias("p95_response_time_ms"),
        count_if(F.col("criticality") == "critical").alias("critical_app_event_count"),
    )
    windows = flagged_windows.groupBy(
        "event_date", F.col("owner_team_id").alias("team_id"), "environment"
    ).agg(F.count(F.lit(1)).alias("incident_window_count"))
    with_windows = daily.join(windows, ["event_date", "team_id", "environment"], "left")
    daily_run_budget = F.col("run_budget") / F.lit(365.0)
    return _with_budget(with_windows, budgets).select(
        "team_id", "team_name", "team_domain", "environment", "app_count", "event_count",
        "error_5xx_count", _rate("error_5xx_count").alias("error_5xx_rate"),
        "sla_breach_count", _rate("sla_breach_count").alias("sla_breach_rate"),
        "avg_response_time_ms", "p95_response_time_ms", "critical_app_event_count",
        F.coalesce(F.col("incident_window_count"), F.lit(0).cast("bigint")).alias("incident_window_count"),
        "budget_year", "currency", "annual_budget", "run_budget", "cloud_budget", "compliance_budget",
        "run_budget_ratio",
        daily_run_budget.alias("daily_run_budget"),
        (daily_run_budget / (F.col("event_count") / F.lit(1000.0))).alias("run_cost_per_1k_events"),
        "budget_year_mismatch",
        F.lit(run_id).alias("run_id"),
        "event_date",
    )


def build_deployment_metrics(events: DataFrame, deployments: DataFrame, run_id: str) -> DataFrame:
    """Une ligne par deployment_id vu dans les événements ; attributs issus du référentiel."""
    per_deployment = events.groupBy("deployment_id").agg(
        F.count(F.lit(1)).alias("event_count"),
        count_if(F.col("event_ts") < F.col("deployed_at")).alias("events_before_deployment"),
        F.min("event_ts").alias("first_event_ts"),
        F.max("event_ts").alias("last_event_ts"),
        count_if(F.col("is_error_5xx")).alias("_error_5xx_count"),
        count_if(F.col("is_sla_breach_calc")).alias("_sla_breach_count"),
        F.percentile_approx("response_time_ms", 0.95, PERCENTILE_ACCURACY).alias("p95_response_time_ms"),
    )
    reference = deployments.select(
        "deployment_id",
        F.col("deployment_app_id").alias("app_id"),
        F.col("deployment_build_version").alias("build_version"),
        "deployment_strategy",
        "deployed_at",
    )
    return per_deployment.join(F.broadcast(reference), "deployment_id", "left").select(
        "deployment_id", "app_id", "build_version", "deployment_strategy", "deployed_at",
        "event_count", "events_before_deployment", "first_event_ts", "last_event_ts",
        _rate("_error_5xx_count").alias("error_5xx_rate"),
        _rate("_sla_breach_count").alias("sla_breach_rate"),
        "p95_response_time_ms",
        F.lit(run_id).alias("run_id"),
    )

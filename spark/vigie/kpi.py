"""Indicateurs operationnels.

Perimetre SLA : uniquement les environnements listes dans kpi.sla_scope_environments (prod).
Le trafic preprod represente ~25 % des evenements du jeu ; le melanger a la prod fausserait
la disponibilite mesuree. Il reste visible via la colonne out_of_scope_events.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F


def _scope(events, cfg):
    return events.filter(F.col("environment").isin(cfg["kpi"]["sla_scope_environments"]))


def _aggs():
    return [
        F.count(F.lit(1)).alias("requests"),
        F.sum(F.col("is_5xx").cast("int")).alias("errors_5xx"),
        F.sum(F.col("sla_breach").cast("int")).alias("sla_breaches"),
        F.round(F.avg("response_time_ms"), 1).alias("avg_rt_ms"),
        F.percentile_approx("response_time_ms", 0.50, 1000).alias("p50_rt_ms"),
        F.percentile_approx("response_time_ms", 0.95, 1000).alias("p95_rt_ms"),
        F.percentile_approx("response_time_ms", 0.99, 1000).alias("p99_rt_ms"),
        F.max("response_time_ms").alias("max_rt_ms"),
        F.countDistinct("session_id").alias("sessions"),
        F.sum("retry_count").cast("long").alias("retries"),
    ]


def hourly_health(events, cfg):
    h = cfg["kpi"]["health"]
    return (
        _scope(events, cfg)
        .groupBy("event_month", "event_date", "event_hour", "app_id", "app_name", "team_id",
                 "criticality", "sla_ms")
        .agg(*_aggs())
        .withColumn("hour_ts", F.to_timestamp(F.format_string(
            "%s %02d:00:00", F.col("event_date").cast("string"), F.col("event_hour"))))
        .withColumn("error_rate", F.round(F.col("errors_5xx") / F.col("requests"), 4))
        .withColumn("breach_rate", F.round(F.col("sla_breaches") / F.col("requests"), 4))
        .withColumn("availability_pct", F.round(100 * (1 - F.col("error_rate")), 2))
        .withColumn(
            "health_status",
            F.when(F.col("error_rate") >= h["critical_error_rate"], "CRITICAL")
            .when((F.col("error_rate") >= h["degraded_error_rate"])
                  | (F.col("breach_rate") >= h["degraded_breach_rate"]), "DEGRADED")
            .otherwise("OK"))
    )


def daily_app_kpi(events, hourly, refs, cfg):
    sla = refs["sla_contracts"].select("app_id", "availability_target", "rto_minutes")
    daily = (
        _scope(events, cfg)
        .groupBy("event_month", "event_date", "app_id", "app_name", "team_id",
                 "criticality", "tier", "sla_ms")
        .agg(*_aggs(),
             F.countDistinct("build_version").alias("builds_seen"))
    )
    out_scope = (
        events.filter(~F.col("environment").isin(cfg["kpi"]["sla_scope_environments"]))
        .groupBy("event_date", "app_id").agg(F.count(F.lit(1)).alias("out_of_scope_events"))
    )
    hours = hourly.groupBy("event_date", "app_id").agg(
        F.sum((F.col("health_status") != "OK").cast("int")).alias("degraded_hours"),
        F.sum((F.col("health_status") == "CRITICAL").cast("int")).alias("critical_hours"))
    return (
        daily.join(F.broadcast(sla), "app_id", "left")
        .join(out_scope, ["event_date", "app_id"], "left")
        .join(hours, ["event_date", "app_id"], "left")
        .fillna({"out_of_scope_events": 0, "degraded_hours": 0, "critical_hours": 0})
        .withColumn("error_rate", F.round(F.col("errors_5xx") / F.col("requests"), 4))
        .withColumn("breach_rate", F.round(F.col("sla_breaches") / F.col("requests"), 4))
        .withColumn("availability_pct", F.round(100 * (1 - F.col("errors_5xx") / F.col("requests")), 3))
        .withColumn("slo_met", F.col("availability_pct") >= F.col("availability_target"))
        # budget d'erreur = nombre d'echecs toleres par la cible ; burn > 1 = budget depasse
        .withColumn("error_budget", F.round(
            F.col("requests") * (100 - F.col("availability_target")) / 100, 2))
        .withColumn("budget_burn_rate", F.round(F.col("errors_5xx") / F.col("error_budget"), 2))
    )


def latest_budgets(refs):
    """Budget le plus recent par equipe. Le referentiel ne contient que 2026 : il est aussi
    applique a decembre 2025 (choix documente, colonne budget_year conservee)."""
    w = Window.partitionBy("team_id").orderBy(F.col("budget_year").desc())
    return (
        refs["team_budgets"].withColumn("_r", F.row_number().over(w))
        .filter("_r = 1").drop("_r")
    )


def daily_team_kpi(app_daily, refs):
    teams = refs["teams"].select("team_id", "team_name", F.col("domain").alias("team_domain"))
    budgets = latest_budgets(refs).select(
        "team_id", "budget_year", "currency", "annual_budget", "run_budget", "cloud_budget",
        "compliance_budget", "run_budget_ratio")
    team = (
        app_daily.groupBy("event_month", "event_date", "team_id")
        .agg(
            F.countDistinct("app_id").alias("apps"),
            F.sum("requests").alias("requests"),
            F.sum("errors_5xx").alias("errors_5xx"),
            F.sum("sla_breaches").alias("sla_breaches"),
            F.sum("degraded_hours").alias("degraded_hours"),
            F.sum("critical_hours").alias("critical_hours"),
            F.sum(F.col("slo_met").cast("int")).alias("apps_slo_met"),
            F.max("budget_burn_rate").alias("worst_burn_rate"),
            F.round(F.sum(F.col("p95_rt_ms") * F.col("requests")) / F.sum("requests"), 1)
            .alias("weighted_p95_rt_ms"),
        )
        .join(F.broadcast(teams), "team_id", "left")
        .join(F.broadcast(budgets), "team_id", "left")
    )
    hour_cost = F.col("run_budget") / F.lit(365 * 24)
    return (
        team
        .withColumn("error_rate", F.round(F.col("errors_5xx") / F.col("requests"), 4))
        .withColumn("availability_pct", F.round(100 * (1 - F.col("errors_5xx") / F.col("requests")), 3))
        .withColumn("run_budget_per_day", F.round(F.col("run_budget") / 365, 2))
        # exposition indicative : heures degradees valorisees au cout horaire du run de l'equipe
        .withColumn("degraded_cost_eur", F.round(F.col("degraded_hours") * hour_cost, 2))
        .withColumn("degraded_cost_share_pct",
                    F.round(100 * F.col("degraded_cost_eur") / F.col("run_budget_per_day"), 2))
    )

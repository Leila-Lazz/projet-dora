"""Impact des deploiements et indicateurs de livraison (metriques "DORA DevOps").

Pour chaque deploiement du referentiel, on compare le trafic prod de l'application dans les
window_hours precedant et suivant deployed_at (fenetres temporelles, pas le deployment_id
porte par les logs : 47 % des logs pointent vers un deploiement pas encore realise, voir F01).

Verdict par test de difference de deux proportions (taux de 5xx avant / apres) :
z = (p_apres - p_avant) / sqrt(p (1 - p) (1/n_avant + 1/n_apres))
"""
from pyspark.sql import functions as F


def deployment_impact(events, refs, cfg):
    wh = cfg["changes"]["window_hours"]
    zt = cfg["changes"]["z_threshold"]
    deps = refs["deployments"].select(
        "deployment_id", F.col("app_id").alias("d_app"), "build_version", "deployed_at", "strategy")

    prod = events.filter("is_prod").select(
        "app_id", "event_ts", "is_5xx", "response_time_ms", "deployment_id")
    joined = (
        prod.join(F.broadcast(deps.withColumnRenamed("deployment_id", "dep_id")),
                  (F.col("app_id") == F.col("d_app"))
                  & (F.col("event_ts") >= F.col("deployed_at") - F.expr(f"INTERVAL {wh} HOURS"))
                  & (F.col("event_ts") < F.col("deployed_at") + F.expr(f"INTERVAL {wh} HOURS")))
        .withColumn("phase", F.when(F.col("event_ts") < F.col("deployed_at"), "before")
                    .otherwise("after"))
    )
    agg = joined.groupBy("dep_id").agg(*[
        expr for phase in ("before", "after") for expr in (
            F.sum(F.when(F.col("phase") == phase, 1).otherwise(0)).alias(f"n_{phase}"),
            F.sum(F.when((F.col("phase") == phase) & F.col("is_5xx"), 1).otherwise(0))
            .alias(f"err_{phase}"),
            F.percentile_approx(F.when(F.col("phase") == phase, F.col("response_time_ms")),
                                0.95, 1000).alias(f"p95_{phase}"),
        )
    ])
    early_tags = (
        events.filter(F.col("event_ts") < F.col("deployed_at"))
        .groupBy("deployment_id").agg(F.count(F.lit(1)).alias("events_tagged_before_release"))
    )
    p_b = F.col("err_before") / F.col("n_before")
    p_a = F.col("err_after") / F.col("n_after")
    p = (F.col("err_before") + F.col("err_after")) / (F.col("n_before") + F.col("n_after"))
    se = F.sqrt(p * (1 - p) * (1 / F.col("n_before") + 1 / F.col("n_after")))
    return (
        deps.join(agg, deps.deployment_id == agg.dep_id, "left").drop("dep_id")
        .withColumnRenamed("d_app", "app_id")
        .join(early_tags, "deployment_id", "left")
        .fillna({"events_tagged_before_release": 0})
        .withColumn("error_rate_before", F.round(p_b, 4))
        .withColumn("error_rate_after", F.round(p_a, 4))
        .withColumn("delta_error_pts", F.round(100 * (p_a - p_b), 2))
        .withColumn("delta_p95_ms", F.col("p95_after") - F.col("p95_before"))
        .withColumn("z_score", F.round((p_a - p_b) / se, 2))
        .withColumn("verdict",
                    F.when(F.col("n_before").isNull() | (F.col("n_before") == 0)
                           | (F.col("n_after") == 0), "DONNEES_INSUFFISANTES")
                    .when(F.col("z_score") >= zt, "REGRESSION")
                    .when(F.col("z_score") <= -zt, "AMELIORATION")
                    .otherwise("STABLE"))
        .withColumn("window_hours", F.lit(wh))
    )


def team_delivery(impact, incidents, refs, period_days):
    apps = refs["applications"].select("app_id", "team_id")
    dep = (
        impact.join(apps, "app_id")
        .groupBy("team_id").agg(
            F.count(F.lit(1)).alias("deployments"),
            F.sum((F.col("verdict") == "REGRESSION").cast("int")).alias("failed_changes"),
            F.round(F.avg("delta_error_pts"), 2).alias("avg_delta_error_pts"))
    )
    if "day_replay_of" in incidents.columns:
        # un incident clone sur un jour rejoue ne doit pas etre compte deux fois
        incidents = incidents.filter(F.col("day_replay_of").isNull())
    inc = incidents.groupBy("team_id").agg(
        F.count(F.lit(1)).alias("incidents"),
        F.sum((F.col("dora_class") == "MAJEUR").cast("int")).alias("major_incidents"),
        F.round(F.avg("duration_min"), 1).alias("mttr_minutes"),
        F.round(F.sum("estimated_cost_eur"), 2).alias("incident_cost_eur"))
    teams = refs["teams"].select("team_id", "team_name")
    return (
        teams.join(dep, "team_id", "left").join(inc, "team_id", "left")
        .fillna({"deployments": 0, "failed_changes": 0, "incidents": 0, "major_incidents": 0})
        .withColumn("deploys_per_week", F.round(F.col("deployments") / (period_days / 7.0), 2))
        .withColumn("change_failure_rate", F.round(
            F.when(F.col("deployments") > 0, F.col("failed_changes") / F.col("deployments")), 3))
        .withColumn("period_days", F.lit(period_days))
    )

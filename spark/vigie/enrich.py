"""Enrichissement des logs avec les referentiels.

Les referentiels font quelques dizaines de lignes : ils sont diffuses (broadcast) a tous
les executeurs, ce qui evite de redistribuer (shuffle) les 900 000 evenements.
"""
from pyspark.sql import functions as F


def enrich(logs, refs):
    apps = refs["applications"].select(
        "app_id", "app_name", F.col("team_id").alias("ref_team_id"),
        "criticality", "tier", "runtime", "primary_region")
    teams = refs["teams"].select(
        F.col("team_id").alias("ref_team_id"), "team_name", F.col("domain").alias("team_domain"))
    sla = refs["sla_contracts"]
    deps = refs["deployments"].select(
        "deployment_id", F.col("app_id").alias("dep_app_id"), "deployed_at",
        F.col("strategy").alias("deploy_strategy"))
    services = refs["services"].select("app_id", F.col("endpoint").alias("ref_endpoint"))

    df = (
        logs
        .join(F.broadcast(apps), "app_id", "left")
        .join(F.broadcast(teams), "ref_team_id", "left")
        .join(F.broadcast(sla), "app_id", "left")
        .join(F.broadcast(deps), "deployment_id", "left")
        .join(F.broadcast(services), "app_id", "left")
    )
    return (
        df
        .withColumn("error_code", F.when(F.trim("error_code") != "", F.col("error_code")))
        .withColumn("event_month", F.date_format("event_date", "yyyy-MM"))
        .withColumn("is_prod", F.col("environment") == "prod")
        .withColumn("is_5xx", F.col("status_code") >= 500)
        .withColumn("is_4xx", F.col("status_code").between(400, 499))
        .withColumn("latency_ratio", F.round(F.col("response_time_ms") / F.col("sla_ms"), 3))
        .withColumn("sla_breach", F.col("response_time_ms") > F.col("sla_ms"))
        .withColumn("minutes_since_deploy",
                    F.round((F.unix_timestamp("event_ts") - F.unix_timestamp("deployed_at")) / 60, 1))
    )


# colonnes publiees dans processed/events (ordre stable = schema Hive stable)
EVENT_COLUMNS = [
    "event_id", "event_ts", "event_hour", "app_id", "app_name", "team_id", "team_name",
    "team_domain", "criticality", "tier", "service_name", "environment", "is_prod", "region",
    "primary_region", "endpoint", "event_type", "severity", "status_code", "is_5xx", "is_4xx",
    "error_code", "response_time_ms", "sla_ms", "latency_ratio", "sla_breach", "bytes_in",
    "bytes_out", "retry_count", "request_id", "trace_id", "session_id", "user_type", "channel",
    "dependency", "deployment_id", "build_version", "deploy_strategy", "deployed_at",
    "minutes_since_deploy", "host", "pod_name", "message", "dq_flags", "run_id", "event_date",
]

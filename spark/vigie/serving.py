"""Preparation des donnees servies par HBase.

Les RowKey sont calculees ici, par Spark, pour qu'il n'y ait qu'une seule definition.
Chaque export est un TSV dont l'en-tete donne la colonne HBase (famille:qualifier).
HBase ne recoit que des agregats, des incidents et un index des requetes en echec :
jamais la copie complete des evenements (qui restent dans processed/events).
"""
from pyspark.sql import functions as F

REV_MAX = 9999999999  # RowKey inversee : les heures les plus recentes sortent en premier


def _rev_hour(col):
    return F.lpad((F.lit(REV_MAX) - F.unix_timestamp(col)).cast("string"), 10, "0")


def _s(col):
    return F.coalesce(F.col(col).cast("string"), F.lit(""))


def incident_rows(incidents, base):
    return incidents.select(
        F.col("incident_id").alias("rowkey"),
        *[_s(c).alias("i:" + c) for c in [
            "app_id", "team_id", "criticality", "start_ts", "end_ts", "duration_min",
            "error_count", "requests_during", "failure_ratio", "customer_sessions",
            "regions", "top_dependency", "top_error_code", "top_pod", "estimated_cost_eur",
            "dora_class", "criteria_met", "status", "day_replay_of"]],
        F.concat(F.lit(base + "/processed/events/event_date="), F.col("event_date").cast("string"))
        .alias("l:events_partition"),
        F.lit(base + "/processed/incidents").alias("l:incidents_dataset"),
        F.col("run_id").alias("l:run_id"),
    )


def app_health_rows(hourly):
    return hourly.select(
        F.concat(F.col("app_id"), F.lit("#"), _rev_hour("hour_ts")).alias("rowkey"),
        *[_s(c).alias("h:" + c) for c in [
            "hour_ts", "health_status", "requests", "errors_5xx", "error_rate",
            "breach_rate", "p95_rt_ms", "sla_ms", "availability_pct"]],
    )


def sla_feed_rows(hourly):
    return hourly.filter(F.col("health_status") != "OK").select(
        F.concat(_rev_hour("hour_ts"), F.lit("#"), F.col("app_id")).alias("rowkey"),
        *[_s(c).alias("s:" + c) for c in [
            "app_id", "team_id", "hour_ts", "health_status", "breach_rate", "error_rate",
            "p95_rt_ms", "sla_ms"]],
    )


def request_rows(events, cfg, base):
    """Index des requetes en echec. RowKey salee : request_id est croissant
    (req-AAAAMMJJ-NNNNNNNN), sans sel toutes les ecritures du jour iraient sur la meme region."""
    sv = cfg["serving"]
    salt = F.lpad(F.pmod(F.crc32(F.col("request_id")), F.lit(sv["request_salt_buckets"]))
                  .cast("string"), 2, "0")
    return events.filter(F.col("status_code") >= sv["request_min_status"]).select(
        F.concat(salt, F.lit("|"), F.col("request_id")).alias("rowkey"),
        *[_s(c).alias("r:" + c) for c in [
            "app_id", "event_ts", "environment", "status_code", "error_code",
            "response_time_ms", "dependency", "trace_id", "session_id", "pod_name"]],
        F.concat(F.lit(base + "/processed/events/event_date="), F.col("event_date").cast("string"))
        .alias("r:hdfs_partition"),
    )

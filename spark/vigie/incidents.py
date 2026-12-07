"""Detection et classification des incidents.

1. Detection par rafales ("gaps and islands") : pour chaque application, les erreurs 5xx
   de prod sont triees dans le temps ; une nouvelle rafale commence quand l'ecart avec
   l'erreur precedente depasse gap_minutes. Une rafale d'au moins min_errors erreurs
   devient un incident a investiguer.
2. Piste de cause : dependance, error_code et pod les plus frequents dans la rafale.
3. Classification inspiree des criteres du reglement DORA (RTS de classification des
   incidents TIC) : service critique touche, clients touches, duree, etendue geographique,
   impact economique, risque sur les donnees.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from vigie.kpi import latest_budgets


def detect_bursts(events, cfg):
    ic = cfg["incidents"]
    errors = events.filter(F.col("is_prod") & F.col("is_5xx"))
    w = Window.partitionBy("app_id").orderBy("event_ts", "event_id")
    flagged = (
        errors
        .withColumn("_prev", F.lag("event_ts").over(w))
        .withColumn("_new", F.when(
            F.col("_prev").isNull()
            | ((F.unix_timestamp("event_ts") - F.unix_timestamp("_prev")) > ic["gap_minutes"] * 60),
            1).otherwise(0))
        .withColumn("burst_seq", F.sum("_new").over(w.rowsBetween(Window.unboundedPreceding, 0)))
    )
    bursts = (
        flagged.groupBy("app_id", "burst_seq")
        .agg(F.min("event_ts").alias("start_ts"), F.max("event_ts").alias("end_ts"),
             F.count(F.lit(1)).alias("error_count"))
        .filter(F.col("error_count") >= ic["min_errors"])
        .withColumn("incident_id", F.concat(
            F.lit("INC-"), F.date_format("start_ts", "yyyyMMdd-HHmm"), F.lit("-"), F.col("app_id")))
    )
    members = flagged.join(bursts.select("app_id", "burst_seq", "incident_id"),
                           ["app_id", "burst_seq"])
    return bursts, members


def _top(members, col, alias):
    w = Window.partitionBy("incident_id").orderBy(F.col("n").desc(), F.col(col))
    total = members.groupBy("incident_id").agg(F.count(F.lit(1)).alias("t"))
    return (
        members.filter(F.col(col).isNotNull())
        .groupBy("incident_id", col).agg(F.count(F.lit(1)).alias("n"))
        .withColumn("_r", F.row_number().over(w)).filter("_r = 1")
        .join(total, "incident_id")
        .select("incident_id", F.col(col).alias(alias),
                F.round(F.col("n") / F.col("t"), 2).alias(alias + "_share"))
    )


def build_incidents(events, refs, cfg, fingerprints=None):
    cc = cfg["incidents"]["classification"]
    bursts, members = detect_bursts(events, cfg)

    impact = members.groupBy("incident_id").agg(
        F.countDistinct("session_id").alias("impacted_sessions"),
        F.countDistinct(F.when(F.col("user_type") == "customer", F.col("session_id")))
        .alias("customer_sessions"),
        F.countDistinct("region").alias("region_count"),
        F.array_join(F.array_sort(F.collect_set("region")), ",").alias("regions"),
        F.countDistinct("pod_name").alias("pods_affected"),
        F.round(F.avg("response_time_ms"), 0).alias("avg_error_rt_ms"),
        F.first("event_date").alias("event_date"),
    )

    # trafic total de l'application pendant l'incident (jointure par intervalle)
    win = bursts.select("incident_id", F.col("app_id").alias("w_app"), "start_ts", "end_ts")
    traffic = (
        events.filter("is_prod").select("app_id", "event_ts")
        .join(F.broadcast(win), (F.col("app_id") == F.col("w_app"))
              & F.col("event_ts").between(F.col("start_ts"), F.col("end_ts")))
        .groupBy("incident_id").agg(F.count(F.lit(1)).alias("requests_during"))
    )

    apps = refs["applications"].select("app_id", "app_name", "team_id", "criticality", "tier")
    sla = refs["sla_contracts"].select("app_id", "rto_minutes", "availability_target")
    budgets = latest_budgets(refs).select("team_id", "run_budget")
    minute_cost = F.col("run_budget") / F.lit(365 * 24 * 60)

    inc = (
        bursts.drop("burst_seq")
        .join(impact, "incident_id")
        .join(traffic, "incident_id", "left")
        .join(_top(members, "dependency", "top_dependency"), "incident_id", "left")
        .join(_top(members, "error_code", "top_error_code"), "incident_id", "left")
        .join(_top(members, "pod_name", "top_pod"), "incident_id", "left")
        .join(F.broadcast(apps), "app_id", "left")
        .join(F.broadcast(sla), "app_id", "left")
        .join(F.broadcast(budgets), "team_id", "left")
        .withColumn("event_month", F.date_format("event_date", "yyyy-MM"))
        .withColumn("duration_min", F.greatest(
            F.lit(1.0), F.round((F.unix_timestamp("end_ts") - F.unix_timestamp("start_ts")) / 60, 1)))
        .withColumn("failure_ratio", F.round(F.col("error_count") / F.col("requests_during"), 3))
        .withColumn("estimated_cost_eur", F.round(F.col("duration_min") * minute_cost, 2))
        .withColumn("rto_exceeded", F.col("duration_min") > F.col("rto_minutes"))
    )

    # criteres (1 = rempli)
    inc = (
        inc
        .withColumn("c_critical_service", (F.col("criticality") == "critical") | (F.col("tier") == "tier_1"))
        .withColumn("c_clients", F.col("customer_sessions") >= cc["customer_sessions_threshold"])
        .withColumn("c_duration", F.col("duration_min") >= cc["duration_minutes_threshold"])
        .withColumn("c_geography", F.col("region_count") >= cc["regions_threshold"])
        .withColumn("c_economic", F.col("estimated_cost_eur") >= cc["cost_eur_threshold"])
        # risque donnees : la dependance dominante de la rafale est un stockage de donnees
        .withColumn("c_data", F.coalesce(
            F.col("top_dependency").isin(cc["data_dependencies"]), F.lit(False)))
    )
    others = sum(F.col(c).cast("int") for c in
                 ["c_clients", "c_duration", "c_geography", "c_economic"])
    inc = (
        inc.withColumn("criteria_met", others + F.col("c_critical_service").cast("int")
                       + F.col("c_data").cast("int"))
        .withColumn(
            "dora_class",
            F.when(F.col("c_critical_service") & (F.col("c_data") | (others >= 2)), "MAJEUR")
            .when(F.col("c_critical_service") | (others >= 2), "SIGNIFICATIF")
            .otherwise("MINEUR"))
        .withColumn("status", F.lit("A_QUALIFIER"))
    )
    if fingerprints is not None:
        # un incident survenu un jour "rejoue" est le clone d'un incident deja compte
        inc = inc.join(F.broadcast(fingerprints.select(
            "event_date", F.col("replay_of").alias("day_replay_of"))), "event_date", "left")
    else:
        inc = inc.withColumn("day_replay_of", F.lit(None).cast("string"))
    return inc, members

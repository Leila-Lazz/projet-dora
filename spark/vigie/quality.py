"""Regles de qualite a deux niveaux.

- REJECT : la ligne est inexploitable -> audit/rejects, elle ne va pas dans processed.
- FLAG   : la ligne est exploitable mais suspecte -> conservee, code ajoute dans dq_flags.

Les regles sont declarees comme des donnees (catalogue) : chaque regle a un identifiant,
un niveau, une description et une condition Spark qui vaut vrai si la regle est violee.
Toutes les regles sont evaluees en une seule passe sur les donnees.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from vigie.contracts import CORRUPT_COL, LOG_HEADER, MANDATORY_LOG_FIELDS


def _safe(cond):
    """Une condition nulle (valeur manquante) ne declenche pas la regle :
    l'absence de valeur est traitee par R02 uniquement."""
    return F.coalesce(cond, F.lit(False))


def rule_catalogue(cfg):
    q = cfg["quality"]
    c = F.col
    missing = None
    for name in MANDATORY_LOG_FIELDS:
        cond = c(name).isNull()
        missing = cond if missing is None else (missing | cond)

    rules = [
        ("R01_UNPARSABLE", "REJECT",
         "Ligne CSV illisible ou valeur non conforme au type attendu",
         c(CORRUPT_COL).isNotNull()),
        ("R02_MISSING_FIELD", "REJECT",
         "Champ obligatoire absent (" + ", ".join(MANDATORY_LOG_FIELDS) + ")",
         missing),
        ("R03_PARTITION_MISMATCH", "REJECT",
         "event_date / event_hour incoherents avec event_ts ou avec le dossier HDFS",
         (c("event_date") != c("partition_date"))
         | (F.to_date("event_ts") != c("event_date"))
         | (F.hour("event_ts") != c("event_hour"))),
        ("R04_STATUS_DOMAIN", "REJECT",
         "status_code hors domaine HTTP [100-599]",
         ~c("status_code").between(100, 599)),
        ("R05_MEASURE_RANGE", "REJECT",
         "Mesure negative ou temps de reponse > %d ms" % q["max_response_time_ms"],
         (c("response_time_ms") < 0) | (c("response_time_ms") > q["max_response_time_ms"])
         | (c("bytes_in") < 0) | (c("bytes_out") < 0) | (c("retry_count") < 0)),
        ("R06_UNKNOWN_APP", "REJECT",
         "app_id absent du referentiel applications",
         c("app_id").isNotNull() & c("app_name").isNull()),
        ("R07_TEAM_MISMATCH", "REJECT",
         "team_id du log different de l'equipe proprietaire dans le referentiel",
         c("app_name").isNotNull() & (c("team_id") != c("ref_team_id"))),
        ("R08_DOMAIN_VALUE", "REJECT",
         "environment ou severity hors des valeurs autorisees",
         ~c("environment").isin(q["allowed_environments"])
         | ~c("severity").isin(q["allowed_severities"])),
        ("R09_DUPLICATE_EVENT", "REJECT",
         "event_id deja vu dans le lot (seule la premiere occurrence est gardee)",
         c("_dup_rank") > 1),

        ("F01_DEPLOY_BEFORE_RELEASE", "FLAG",
         "Evenement rattache a un deploiement posterieur a l'evenement",
         c("event_ts") < c("deployed_at")),
        ("F02_UNKNOWN_DEPLOYMENT", "FLAG",
         "deployment_id inconnu ou rattache a une autre application",
         (c("deployment_id").isNotNull() & c("deployed_at").isNull())
         | (c("dep_app_id") != c("app_id"))),
        ("F03_ERROR_WITHOUT_CODE", "FLAG",
         "Erreur 5xx sans error_code : diagnostic impossible",
         (c("status_code") >= 500) & c("error_code").isNull()),
        ("F04_SEVERITY_STATUS", "FLAG",
         "severity incoherente avec le status_code",
         ((c("status_code") >= 500) & (c("severity") != "ERROR"))
         | ((c("status_code") < 400) & c("severity").isin("ERROR", "FATAL"))),
        ("F05_SLA_FLAG_MISMATCH", "FLAG",
         "is_sla_breach different du recalcul response_time_ms > sla_ms",
         c("is_sla_breach") != (c("response_time_ms") > c("sla_ms"))),
        ("F06_LATENCY_OUTLIER", "FLAG",
         "Temps de reponse superieur a %d fois le SLA" % q["outlier_sla_factor"],
         c("response_time_ms") > c("sla_ms") * q["outlier_sla_factor"]),
        ("F07_ENDPOINT_MISMATCH", "FLAG",
         "endpoint different de celui declare dans le referentiel services",
         c("ref_endpoint").isNotNull() & (c("endpoint") != c("ref_endpoint"))),
    ]
    return rules


def rules_as_rows(cfg):
    return [(rid, level, desc) for rid, level, desc, _ in rule_catalogue(cfg)]


def check_headers(fs, files):
    """Controle du contrat au niveau fichier : l'en-tete doit etre exactement celui attendu."""
    accepted, refused = [], []
    for path, size in files:
        header = (fs.first_line(path) or "").strip().lstrip("﻿")
        if header.split(",") == LOG_HEADER and size > 0:
            accepted.append(path)
        else:
            refused.append((path, header[:300]))
    return accepted, refused


def evaluate(df, cfg):
    """Ajoute les colonnes reject_rules (array), reject_reason et dq_flags (string)."""
    dup_window = Window.partitionBy("event_id").orderBy(F.col("event_ts").asc_nulls_last(),
                                                         F.col("source_file"))
    df = df.withColumn(
        "_dup_rank",
        F.when(F.col("event_id").isNull(), F.lit(1)).otherwise(F.row_number().over(dup_window)))

    checks = [F.when(_safe(cond), F.lit(rid)) for rid, _, _, cond in rule_catalogue(cfg)]
    df = df.withColumn("_violations", F.filter(F.array(*checks), lambda x: x.isNotNull()))
    df = (
        df.withColumn("reject_rules", F.filter("_violations", lambda x: x.startswith("R")))
        .withColumn("dq_flags_arr", F.filter("_violations", lambda x: x.startswith("F")))
        .withColumn("is_rejected", F.size("reject_rules") > 0)
        .withColumn("reject_reason", F.element_at("reject_rules", 1))
        .withColumn("dq_flags", F.when(F.size("dq_flags_arr") > 0,
                                       F.array_join("dq_flags_arr", ",")))
        .drop("_dup_rank")
    )
    return df


def dq_results(classified, cfg, run_id):
    """Une ligne par (date de partition, regle) : nombre de violations et taux."""
    levels = {rid: level for rid, level, _ in rules_as_rows(cfg)}
    level_map = F.create_map(*[x for kv in levels.items() for x in (F.lit(kv[0]), F.lit(kv[1]))])

    totals = classified.groupBy("partition_date").agg(
        F.count(F.lit(1)).alias("rows_checked"),
        F.sum(F.col("is_rejected").cast("int")).alias("rows_rejected"),
    )
    by_rule = (
        classified.select("partition_date", F.explode("_violations").alias("rule_id"))
        .groupBy("partition_date", "rule_id").agg(F.count(F.lit(1)).alias("violations"))
    )
    rules_df = classified.sparkSession.createDataFrame(
        [(r,) for r in levels], "rule_id string")
    grid = totals.crossJoin(F.broadcast(rules_df))

    max_ratio = cfg["quality"]["max_reject_ratio"]
    return (
        grid.join(by_rule, ["partition_date", "rule_id"], "left")
        .fillna({"violations": 0})
        .withColumn("level", level_map[F.col("rule_id")])
        .withColumn("violation_rate", F.round(F.col("violations") / F.col("rows_checked"), 6))
        .withColumn("reject_ratio", F.round(F.col("rows_rejected") / F.col("rows_checked"), 6))
        .withColumn("gate_status",
                    F.when(F.col("reject_ratio") > max_ratio, "QUARANTINED").otherwise("PUBLISHED"))
        .withColumn("run_id", F.lit(run_id))
        .withColumnRenamed("partition_date", "event_date")
    )


FINGERPRINT_COLS = [
    "app_id", "team_id", "service_name", "environment", "region", "endpoint", "event_type",
    "severity", "status_code", "response_time_ms", "bytes_in", "bytes_out", "trace_id",
    "session_id", "user_type", "channel", "dependency", "deployment_id", "build_version",
    "host", "pod_name", "retry_count", "error_code", "is_sla_breach", "message",
]


def day_fingerprints(classified):
    """Empreinte du contenu d'une journee, independante des identifiants et des dates.

    On retire event_id (UUID regenere), la partie date de event_ts / request_id, puis on
    additionne un hash par ligne (somme = insensible a l'ordre des lignes). Deux journees
    de meme empreinte contiennent les memes evenements : l'une est un rejeu de l'autre.
    """
    h = F.xxhash64(
        F.date_format("event_ts", "HH:mm:ss"),
        F.regexp_extract("request_id", r"-(\d+)$", 1),
        *[F.col(c) for c in FINGERPRINT_COLS])
    return (
        classified.groupBy(F.col("partition_date").alias("event_date"))
        .agg(F.count(F.lit(1)).alias("rows"),
             F.sum(F.pmod(h, F.lit(2147483647))).alias("s1"),
             F.sum(F.pmod(h, F.lit(1000000007))).alias("s2"))
        .select("event_date", F.concat_ws("-", "rows", "s1", "s2").alias("fingerprint"))
    )


def resolve_replays(rows):
    """rows : liste (event_date, fingerprint). Retourne {date: date_originale ou None}."""
    first_seen, result = {}, {}
    for d, fp in sorted(rows):
        result[d] = first_seen.get(fp)
        first_seen.setdefault(fp, d)
    return result


def reconcile_with_manifest(classified, manifest):
    """Completude : lignes lues par Spark == lignes deposees (manifeste d'ingestion - en-tete)."""
    read = classified.groupBy("source_rel_path").agg(F.count(F.lit(1)).alias("rows_read"))
    if manifest is None:
        return read.withColumn("rows_expected", F.lit(None).cast("long")) \
                   .withColumn("status", F.lit("NO_MANIFEST"))
    exp = manifest.select(F.col("rel_path").alias("source_rel_path"),
                          (F.col("line_count") - 1).alias("rows_expected"))
    return (
        read.join(exp, "source_rel_path", "left")
        .withColumn("status",
                    F.when(F.col("rows_expected").isNull(), "NOT_IN_MANIFEST")
                    .when(F.col("rows_expected") == F.col("rows_read"), "OK")
                    .otherwise("MISMATCH"))
    )

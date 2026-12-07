"""Contrats de donnees : schemas explicites des fichiers raw et reference.

Aucun inferSchema : le type de chaque colonne est decide ici, une seule fois.
Si un fournisseur change l'ordre ou le nom d'une colonne, le controle d'en-tete
(voir quality.check_headers) bloque le fichier au lieu de produire des donnees fausses.
"""
from pyspark.sql.types import (
    BooleanType, DateType, DoubleType, IntegerType, LongType,
    StringType, StructField, StructType, TimestampType,
)

TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss"
CORRUPT_COL = "_corrupt_record"

# (nom, type, obligatoire)
LOG_COLUMNS = [
    ("event_id", StringType(), True),
    ("event_ts", TimestampType(), True),
    ("event_date", DateType(), True),
    ("event_hour", IntegerType(), True),
    ("app_id", StringType(), True),
    ("team_id", StringType(), True),
    ("service_name", StringType(), False),
    ("environment", StringType(), True),
    ("region", StringType(), False),
    ("endpoint", StringType(), False),
    ("event_type", StringType(), False),
    ("severity", StringType(), True),
    ("status_code", IntegerType(), True),
    ("response_time_ms", IntegerType(), True),
    ("bytes_in", LongType(), False),
    ("bytes_out", LongType(), False),
    ("request_id", StringType(), True),
    ("trace_id", StringType(), False),
    ("session_id", StringType(), False),
    ("user_type", StringType(), False),
    ("channel", StringType(), False),
    ("dependency", StringType(), False),
    ("deployment_id", StringType(), False),
    ("build_version", StringType(), False),
    ("host", StringType(), False),
    ("pod_name", StringType(), False),
    ("retry_count", IntegerType(), False),
    ("error_code", StringType(), False),
    ("is_sla_breach", BooleanType(), False),
    ("message", StringType(), False),
]

LOG_HEADER = [c[0] for c in LOG_COLUMNS]
MANDATORY_LOG_FIELDS = [c[0] for c in LOG_COLUMNS if c[2]]

LOG_SCHEMA = StructType(
    [StructField(name, dtype, True) for name, dtype, _ in LOG_COLUMNS]
    + [StructField(CORRUPT_COL, StringType(), True)]
)

REFERENCES = {
    "applications": StructType([
        StructField("app_id", StringType()),
        StructField("app_name", StringType()),
        StructField("team_id", StringType()),
        StructField("criticality", StringType()),
        StructField("runtime", StringType()),
        StructField("tier", StringType()),
        StructField("primary_region", StringType()),
    ]),
    "teams": StructType([
        StructField("team_id", StringType()),
        StructField("team_name", StringType()),
        StructField("domain", StringType()),
        StructField("location", StringType()),
    ]),
    "team_budgets": StructType([
        StructField("team_id", StringType()),
        StructField("budget_year", IntegerType()),
        StructField("currency", StringType()),
        StructField("annual_budget", LongType()),
        StructField("cloud_budget", LongType()),
        StructField("run_budget", LongType()),
        StructField("compliance_budget", LongType()),
        StructField("run_budget_ratio", DoubleType()),
        StructField("budget_domain", StringType()),
    ]),
    "services": StructType([
        StructField("service_name", StringType()),
        StructField("app_id", StringType()),
        StructField("endpoint", StringType()),
        StructField("audience", StringType()),
        StructField("criticality", StringType()),
    ]),
    "sla_contracts": StructType([
        StructField("app_id", StringType()),
        StructField("sla_ms", IntegerType()),
        StructField("availability_target", DoubleType()),
        StructField("rto_minutes", IntegerType()),
        StructField("rpo_minutes", IntegerType()),
    ]),
    "deployments": StructType([
        StructField("deployment_id", StringType()),
        StructField("app_id", StringType()),
        StructField("build_version", StringType()),
        StructField("deployed_at", TimestampType()),
        StructField("strategy", StringType()),
    ]),
}

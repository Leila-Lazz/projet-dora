-- Zone processed : resultats Spark en Parquet (snappy).
--
-- Hive lit les colonnes Parquet par nom : l'ordre des colonnes du DDL n'a pas d'importance.
-- Les types doivent en revanche etre exactement ceux ecrits par Spark (un BIGINT Parquet
-- ne peut pas etre lu comme INT) : ils sont controles par scripts/05_verify.sh.
-- Partitionnement (voir docs/02_modele_et_partitionnement.md) :
--   events                         event_date   ~10 000 lignes / jour, 1 fichier par jour
--   tables agregees et incidents   event_month  quelques centaines de lignes / jour
--   deployment_impact, delivery    aucune       48 et 6 lignes

USE ${DB};

CREATE EXTERNAL TABLE IF NOT EXISTS events (
  event_id              STRING,
  event_ts              TIMESTAMP,
  event_hour            INT,
  app_id                STRING,
  app_name              STRING,
  team_id               STRING,
  team_name             STRING,
  team_domain           STRING,
  criticality           STRING,
  tier                  STRING,
  service_name          STRING,
  environment           STRING,
  is_prod               BOOLEAN,
  region                STRING,
  primary_region        STRING,
  endpoint              STRING,
  event_type            STRING,
  severity              STRING,
  status_code           INT,
  is_5xx                BOOLEAN,
  is_4xx                BOOLEAN,
  error_code            STRING,
  response_time_ms      INT,
  sla_ms                INT     COMMENT 'objectif de latence (ref_sla_contracts)',
  latency_ratio         DOUBLE  COMMENT 'response_time_ms / sla_ms',
  sla_breach            BOOLEAN COMMENT 'recalcule : response_time_ms > sla_ms',
  bytes_in              BIGINT,
  bytes_out             BIGINT,
  retry_count           INT,
  request_id            STRING,
  trace_id              STRING,
  session_id            STRING,
  user_type             STRING,
  channel               STRING,
  dependency            STRING,
  deployment_id         STRING,
  build_version         STRING,
  deploy_strategy       STRING,
  deployed_at           TIMESTAMP,
  minutes_since_deploy  DOUBLE,
  host                  STRING,
  pod_name              STRING,
  message               STRING,
  dq_flags              STRING  COMMENT 'codes des regles FLAG violees (audit_dq_rules)',
  run_id                STRING  COMMENT 'execution Spark qui a publie la ligne (audit_runs)'
)
COMMENT 'Evenements controles et enrichis - tries par app_id, event_ts dans chaque fichier'
PARTITIONED BY (event_date DATE)
STORED AS PARQUET
LOCATION '${BASE}/processed/events';

CREATE EXTERNAL TABLE IF NOT EXISTS app_hourly_health (
  event_date        DATE,
  event_hour        INT,
  hour_ts           TIMESTAMP,
  app_id            STRING,
  app_name          STRING,
  team_id           STRING,
  criticality       STRING,
  sla_ms            INT,
  requests          BIGINT,
  errors_5xx        BIGINT,
  sla_breaches      BIGINT,
  avg_rt_ms         DOUBLE,
  p50_rt_ms         INT,
  p95_rt_ms         INT,
  p99_rt_ms         INT,
  max_rt_ms         INT,
  sessions          BIGINT,
  retries           BIGINT,
  error_rate        DOUBLE,
  breach_rate       DOUBLE,
  availability_pct  DOUBLE,
  health_status     STRING COMMENT 'OK / DEGRADED / CRITICAL (seuils conf/vigie.json)'
)
COMMENT 'Sante horaire par application (prod uniquement) - source de vigie:app_health'
PARTITIONED BY (event_month STRING)
STORED AS PARQUET
LOCATION '${BASE}/processed/app_hourly_health';

CREATE EXTERNAL TABLE IF NOT EXISTS app_daily_kpi (
  event_date           DATE,
  app_id               STRING,
  app_name             STRING,
  team_id              STRING,
  criticality          STRING,
  tier                 STRING,
  sla_ms               INT,
  requests             BIGINT,
  errors_5xx           BIGINT,
  sla_breaches         BIGINT,
  avg_rt_ms            DOUBLE,
  p50_rt_ms            INT,
  p95_rt_ms            INT,
  p99_rt_ms            INT,
  max_rt_ms            INT,
  sessions             BIGINT,
  retries              BIGINT,
  builds_seen          BIGINT,
  availability_target  DOUBLE,
  rto_minutes          INT,
  out_of_scope_events  BIGINT  COMMENT 'evenements hors prod, exclus des indicateurs SLA',
  degraded_hours       BIGINT,
  critical_hours       BIGINT,
  error_rate           DOUBLE,
  breach_rate          DOUBLE,
  availability_pct     DOUBLE,
  slo_met              BOOLEAN COMMENT 'availability_pct >= availability_target',
  error_budget         DOUBLE  COMMENT 'nombre d echecs toleres par la cible',
  budget_burn_rate     DOUBLE  COMMENT 'errors_5xx / error_budget (> 1 : budget depasse)'
)
COMMENT 'KPI journaliers par application (prod uniquement)'
PARTITIONED BY (event_month STRING)
STORED AS PARQUET
LOCATION '${BASE}/processed/app_daily_kpi';

CREATE EXTERNAL TABLE IF NOT EXISTS team_daily_kpi (
  event_date               DATE,
  team_id                  STRING,
  team_name                STRING,
  team_domain              STRING,
  apps                     BIGINT,
  requests                 BIGINT,
  errors_5xx               BIGINT,
  sla_breaches             BIGINT,
  degraded_hours           BIGINT,
  critical_hours           BIGINT,
  apps_slo_met             BIGINT,
  worst_burn_rate          DOUBLE,
  weighted_p95_rt_ms       DOUBLE,
  error_rate               DOUBLE,
  availability_pct         DOUBLE,
  budget_year              INT,
  currency                 STRING,
  annual_budget            BIGINT,
  run_budget               BIGINT,
  cloud_budget             BIGINT,
  compliance_budget        BIGINT,
  run_budget_ratio         DOUBLE,
  run_budget_per_day       DOUBLE,
  degraded_cost_eur        DOUBLE COMMENT 'heures degradees x cout horaire du run de l equipe',
  degraded_cost_share_pct  DOUBLE
)
COMMENT 'KPI journaliers par equipe, avec budget et cout indicatif des degradations'
PARTITIONED BY (event_month STRING)
STORED AS PARQUET
LOCATION '${BASE}/processed/team_daily_kpi';

CREATE EXTERNAL TABLE IF NOT EXISTS incidents (
  incident_id           STRING COMMENT 'INC-<AAAAMMJJ>-<HHMM>-<app_id>, RowKey de vigie:incident',
  event_date            DATE,
  app_id                STRING,
  app_name              STRING,
  team_id               STRING,
  criticality           STRING,
  tier                  STRING,
  start_ts              TIMESTAMP,
  end_ts                TIMESTAMP,
  duration_min          DOUBLE,
  error_count           BIGINT,
  requests_during       BIGINT,
  failure_ratio         DOUBLE,
  impacted_sessions     BIGINT,
  customer_sessions     BIGINT,
  region_count          BIGINT,
  regions               STRING,
  pods_affected         BIGINT,
  avg_error_rt_ms       DOUBLE,
  top_dependency        STRING,
  top_dependency_share  DOUBLE,
  top_error_code        STRING,
  top_error_code_share  DOUBLE,
  top_pod               STRING,
  top_pod_share         DOUBLE,
  rto_minutes           INT,
  availability_target   DOUBLE,
  run_budget            BIGINT,
  estimated_cost_eur    DOUBLE,
  rto_exceeded          BOOLEAN,
  c_critical_service    BOOLEAN,
  c_clients             BOOLEAN,
  c_duration            BOOLEAN,
  c_geography           BOOLEAN,
  c_economic            BOOLEAN,
  c_data                BOOLEAN,
  criteria_met          INT,
  dora_class            STRING COMMENT 'MAJEUR / SIGNIFICATIF / MINEUR',
  status                STRING,
  day_replay_of         STRING COMMENT 'non NULL : incident d une journee rejouee (doublon)',
  run_id                STRING
)
COMMENT 'Incidents detectes (rafales de 5xx en prod) et classification inspiree de DORA'
PARTITIONED BY (event_month STRING)
STORED AS PARQUET
LOCATION '${BASE}/processed/incidents';

CREATE EXTERNAL TABLE IF NOT EXISTS deployment_impact (
  deployment_id                 STRING,
  app_id                        STRING,
  build_version                 STRING,
  deployed_at                   TIMESTAMP,
  strategy                      STRING,
  window_hours                  INT,
  n_before                      BIGINT,
  err_before                    BIGINT,
  p95_before                    INT,
  n_after                       BIGINT,
  err_after                     BIGINT,
  p95_after                     INT,
  events_tagged_before_release  BIGINT,
  error_rate_before             DOUBLE,
  error_rate_after              DOUBLE,
  delta_error_pts               DOUBLE,
  delta_p95_ms                  INT,
  z_score                       DOUBLE,
  verdict                       STRING COMMENT 'REGRESSION / AMELIORATION / STABLE / DONNEES_INSUFFISANTES',
  run_id                        STRING
)
COMMENT 'Comparaison avant / apres chaque deploiement (fenetres de window_hours heures)'
STORED AS PARQUET
LOCATION '${BASE}/processed/deployment_impact';

CREATE EXTERNAL TABLE IF NOT EXISTS team_delivery_metrics (
  team_id              STRING,
  team_name            STRING,
  period_days          INT,
  deployments          BIGINT,
  deploys_per_week     DOUBLE,
  failed_changes       BIGINT,
  change_failure_rate  DOUBLE,
  avg_delta_error_pts  DOUBLE,
  incidents            BIGINT COMMENT 'incidents uniques (hors journees rejouees)',
  major_incidents      BIGINT,
  mttr_minutes         DOUBLE,
  incident_cost_eur    DOUBLE,
  run_id               STRING
)
COMMENT 'Indicateurs de livraison par equipe (frequence, taux d echec, MTTR)'
STORED AS PARQUET
LOCATION '${BASE}/processed/team_delivery_metrics';

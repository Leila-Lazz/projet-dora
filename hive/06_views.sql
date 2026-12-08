-- Vues : lecture des donnees brutes typees et syntheses utilisees en analyse et en demonstration.
-- Les vues ne stockent rien : elles sont recalculees a chaque lecture et remplacees a chaque
-- execution de scripts/03_hive.sh.

USE ${DB};

-- Remarque sur les jointures : dans l'image Docker du cours, Hive s'execute en MapReduce et
-- HiveServer2 n'a que 512 Mo. La conversion automatique en map-join lance une tache locale
-- qui echoue (MapredLocalTask, code 1). Les vues utilisees en demonstration sont donc ecrites
-- sans jointure : UNION ALL puis GROUP BY, soit un seul job MapReduce, quels que soient les
-- reglages de la session. Les analyses qui joignent des tables desactivent le map-join.

-- Logs bruts avec event_ts converti en TIMESTAMP (le fichier utilise le separateur 'T').
-- Toujours filtrer sur year / month / day pour ne lire que les dossiers utiles.
-- Le filtre sur event_id ecarte la ligne d'en-tete : skip.header.line.count n'est pas
-- respecte par CombineHiveInputFormat (format d'entree par defaut des jobs MapReduce), un
-- COUNT(*) sur la table brute compte donc une ligne de trop par fichier.
CREATE OR REPLACE VIEW v_raw_logs
COMMENT 'Logs bruts types (event_ts en TIMESTAMP), sans ligne d en-tete'
AS
SELECT
  event_id,
  CAST(regexp_replace(event_ts, 'T', ' ') AS TIMESTAMP) AS event_ts,
  event_date, event_hour, app_id, team_id, service_name, environment, region, endpoint,
  event_type, severity, status_code, response_time_ms, bytes_in, bytes_out, request_id,
  trace_id, session_id, user_type, channel, dependency, deployment_id, build_version, host,
  pod_name, retry_count, error_code, is_sla_breach, message,
  year, month, day
FROM raw_application_logs
WHERE event_id IS NULL OR event_id <> 'event_id';

-- Incidents hors journees rejouees : un incident d'une journee copiee est le clone d'un
-- incident deja compte. C'est la base de comptage des incidents (40 detectes, 13 uniques).
CREATE OR REPLACE VIEW v_incidents_unique
COMMENT 'Incidents uniques (journees originales seulement)'
AS
SELECT *
FROM incidents
WHERE day_replay_of IS NULL;

-- Qualite par journee : quality gate, volume de violations et origine de la journee
-- (originale ou rejeu, d'apres audit_day_fingerprints).
-- audit_dq_results ne contient que la derniere execution de chaque date
-- (ecrasement dynamique de partition).
CREATE OR REPLACE VIEW v_quality_by_day
COMMENT 'Quality gate, violations et detection de rejeu par journee'
AS
SELECT
  event_date,
  MAX(rows_checked) AS rows_checked,
  MAX(rows_rejected) AS rows_rejected,
  MAX(reject_ratio) AS reject_ratio,
  MAX(gate_status) AS gate_status,
  SUM(CASE WHEN level = 'REJECT' THEN violations ELSE 0 END) AS reject_violations,
  SUM(CASE WHEN level = 'FLAG' THEN violations ELSE 0 END) AS flag_violations,
  concat_ws(' ', sort_array(collect_set(CASE WHEN violations > 0 THEN rule_id END)))
    AS rules_violated,
  CASE WHEN MAX(is_fp) = 0 THEN 'INCONNUE'
       WHEN MAX(replay_of) IS NULL THEN 'ORIGINALE'
       ELSE 'REJEU' END AS day_origin,
  MAX(replay_of) AS replay_of,
  MAX(run_id) AS run_id
FROM (
  SELECT event_date, rows_checked, rows_rejected, reject_ratio, gate_status, level, rule_id,
         violations, run_id, CAST(NULL AS STRING) AS replay_of, 0 AS is_fp
  FROM audit_dq_results
  UNION ALL
  SELECT event_date, CAST(NULL AS BIGINT), CAST(NULL AS BIGINT), CAST(NULL AS DOUBLE),
         CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING),
         CAST(NULL AS BIGINT), CAST(NULL AS STRING), replay_of, 1
  FROM audit_day_fingerprints
) u
GROUP BY event_date
HAVING MIN(is_fp) = 0;

-- Tableau de bord par equipe sur toute la periode : disponibilite prod, degradations,
-- cout indicatif (team_daily_kpi) et incidents uniques / livraison (team_delivery_metrics).
CREATE OR REPLACE VIEW v_team_dashboard
COMMENT 'Synthese par equipe : disponibilite, degradations, cout, incidents, livraison'
AS
SELECT
  team_id,
  MAX(team_name) AS team_name,
  MAX(team_domain) AS team_domain,
  COUNT(DISTINCT event_date) AS days,
  SUM(requests) AS requests,
  SUM(errors_5xx) AS errors_5xx,
  ROUND(100 * (1 - SUM(errors_5xx) / SUM(requests)), 2) AS availability_pct,
  ROUND(SUM(sla_breaches) / SUM(requests), 4) AS breach_rate,
  SUM(degraded_hours) AS degraded_hours,
  SUM(critical_hours) AS critical_hours,
  ROUND(SUM(degraded_cost_eur), 2) AS degraded_cost_eur,
  MAX(worst_burn_rate) AS worst_burn_rate,
  MAX(unique_incidents) AS unique_incidents,
  MAX(major_incidents) AS major_incidents,
  MAX(mttr_minutes) AS mttr_minutes,
  MAX(deployments) AS deployments,
  MAX(deploys_per_week) AS deploys_per_week,
  MAX(change_failure_rate) AS change_failure_rate
FROM (
  SELECT team_id, team_name, team_domain, event_date, requests, errors_5xx, sla_breaches,
         degraded_hours, critical_hours, degraded_cost_eur, worst_burn_rate,
         CAST(NULL AS BIGINT) AS unique_incidents, CAST(NULL AS BIGINT) AS major_incidents,
         CAST(NULL AS DOUBLE) AS mttr_minutes, CAST(NULL AS BIGINT) AS deployments,
         CAST(NULL AS DOUBLE) AS deploys_per_week, CAST(NULL AS DOUBLE) AS change_failure_rate
  FROM team_daily_kpi
  UNION ALL
  SELECT team_id, team_name, CAST(NULL AS STRING), CAST(NULL AS DATE), CAST(NULL AS BIGINT),
         CAST(NULL AS BIGINT), CAST(NULL AS BIGINT), CAST(NULL AS BIGINT), CAST(NULL AS BIGINT),
         CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE),
         incidents, major_incidents, mttr_minutes, deployments, deploys_per_week,
         change_failure_rate
  FROM team_delivery_metrics
) u
GROUP BY team_id;

-- Dernier etat horaire connu de chaque application : equivalent Hive de l'acces HBase A2
-- (scan prefixe sur vigie:app_health). Hive doit lire toute la table, HBase une seule ligne.
CREATE OR REPLACE VIEW v_app_latest_health
COMMENT 'Derniere heure connue par application (comparaison avec HBase A2)'
AS
SELECT app_id, team_id, hour_ts, health_status, requests, errors_5xx, error_rate,
       breach_rate, p95_rt_ms, sla_ms, availability_pct
FROM (
  SELECT h.*, ROW_NUMBER() OVER (PARTITION BY app_id ORDER BY hour_ts DESC) AS rn
  FROM app_hourly_health h
) t
WHERE rn = 1;

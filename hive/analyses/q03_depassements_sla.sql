-- Q03 - Depassements de SLA : taux de depassement, p95 / SLA, jours a l'objectif, heures degradees
--
-- Perimetre prod. Le p95 journalier moyen est compare a l'objectif de latence (sla_ms).

USE ${DB};

SELECT
  app_id,
  MAX(criticality) AS criticality,
  MAX(sla_ms) AS sla_ms,
  ROUND(100 * SUM(sla_breaches) / SUM(requests), 1) AS breach_pct,
  ROUND(AVG(p95_rt_ms), 0) AS avg_p95_ms,
  ROUND(AVG(p95_rt_ms) / MAX(sla_ms), 2) AS p95_sla_ratio,
  SUM(degraded_hours) AS degraded_hours,
  SUM(critical_hours) AS critical_hours,
  SUM(CASE WHEN slo_met THEN 1 ELSE 0 END) AS days_slo_met,
  COUNT(*) AS days
FROM app_daily_kpi
GROUP BY app_id
ORDER BY breach_pct DESC;

-- Heures degradees par statut et par mois (seuils de sante dans conf/vigie.json)
SELECT
  event_month,
  SUM(CASE WHEN health_status = 'DEGRADED' THEN 1 ELSE 0 END) AS degraded_hours,
  SUM(CASE WHEN health_status = 'CRITICAL' THEN 1 ELSE 0 END) AS critical_hours,
  COUNT(*) AS hours,
  ROUND(100 * SUM(CASE WHEN health_status <> 'OK' THEN 1 ELSE 0 END) / COUNT(*), 2) AS not_ok_pct
FROM app_hourly_health
GROUP BY event_month
ORDER BY event_month;

-- Les 10 pires heures (taux d'erreur), toutes applications : source du flux vigie:sla_feed
SELECT hour_ts, app_id, health_status, requests, errors_5xx, error_rate, breach_rate, p95_rt_ms, sla_ms
FROM app_hourly_health
WHERE health_status = 'CRITICAL'
ORDER BY error_rate DESC, hour_ts DESC
LIMIT 10;

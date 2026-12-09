-- Q06 - Incidents detectes et incidents uniques par classe (classification inspiree de DORA)
--
-- Un incident detecte sur une journee rejouee (day_replay_of non NULL) est le clone d'un
-- incident deja compte : seuls les incidents uniques entrent dans les indicateurs.

USE ${DB};

SELECT
  dora_class,
  COUNT(*) AS detected,
  SUM(CASE WHEN day_replay_of IS NULL THEN 1 ELSE 0 END) AS unique_incidents,
  ROUND(AVG(duration_min), 1) AS avg_duration_min,
  SUM(CASE WHEN rto_exceeded THEN 1 ELSE 0 END) AS rto_exceeded
FROM incidents
GROUP BY dora_class
ORDER BY unique_incidents DESC;

-- Incidents uniques, du plus grave au moins grave, avec les criteres remplis
SELECT
  incident_id,
  dora_class,
  criteria_met,
  duration_min,
  error_count,
  requests_during,
  failure_ratio,
  customer_sessions,
  region_count,
  top_dependency,
  estimated_cost_eur,
  concat_ws(' ',
    CASE WHEN c_critical_service THEN 'service_critique' END,
    CASE WHEN c_data THEN 'donnees' END,
    CASE WHEN c_clients THEN 'clients' END,
    CASE WHEN c_duration THEN 'duree' END,
    CASE WHEN c_geography THEN 'etendue' END,
    CASE WHEN c_economic THEN 'economique' END) AS criteres
FROM v_incidents_unique
ORDER BY CASE dora_class WHEN 'MAJEUR' THEN 1 WHEN 'SIGNIFICATIF' THEN 2 ELSE 3 END, start_ts;

-- Incidents par equipe et par mois (uniques)
SELECT team_id, event_month, COUNT(*) AS incidents,
       SUM(CASE WHEN dora_class = 'MAJEUR' THEN 1 ELSE 0 END) AS majeurs,
       ROUND(SUM(estimated_cost_eur), 2) AS cost_eur
FROM v_incidents_unique
GROUP BY team_id, event_month
ORDER BY team_id, event_month;

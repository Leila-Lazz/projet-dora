-- Q02 - Applications les plus en erreur (prod) et piste de cause des 5xx
--
-- Classement sur les KPI journaliers (quelques Ko) plutot que sur les 900 000 evenements.
-- budget_burn_rate > 1 : l'application consomme plus que le budget d'erreur de sa cible.

USE ${DB};
SET hive.auto.convert.join=false;

SELECT
  app_id,
  MAX(criticality) AS criticality,
  MAX(availability_target) AS availability_target,
  SUM(requests) AS requests,
  SUM(errors_5xx) AS errors_5xx,
  ROUND(100 * SUM(errors_5xx) / SUM(requests), 2) AS error_rate_pct,
  ROUND(100 * (1 - SUM(errors_5xx) / SUM(requests)), 2) AS availability_pct,
  ROUND(AVG(budget_burn_rate), 1) AS avg_burn_rate,
  SUM(CASE WHEN slo_met THEN 1 ELSE 0 END) AS days_slo_met,
  COUNT(*) AS days
FROM app_daily_kpi
GROUP BY app_id
ORDER BY error_rate_pct DESC;

-- Piste de cause : repartition des 5xx de prod par dependance et par code d'erreur.
-- Une vraie panne de dependance se verrait comme un pic sur une seule ligne.
SELECT
  dependency,
  COALESCE(error_code, '(sans code)') AS error_code,
  COUNT(*) AS errors_5xx,
  ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS share_pct
FROM events
WHERE is_prod AND is_5xx
GROUP BY dependency, COALESCE(error_code, '(sans code)')
ORDER BY errors_5xx DESC
LIMIT 15;

-- Part des 5xx sans error_code (regle F03) : erreurs non diagnosticables
SELECT
  COUNT(*) AS errors_5xx,
  SUM(CASE WHEN error_code IS NULL THEN 1 ELSE 0 END) AS without_code,
  ROUND(100 * SUM(CASE WHEN error_code IS NULL THEN 1 ELSE 0 END) / COUNT(*), 1) AS without_code_pct
FROM events
WHERE is_5xx;

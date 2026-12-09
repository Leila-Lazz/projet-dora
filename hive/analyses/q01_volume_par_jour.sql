-- Q01 - Volume d'evenements par jour : lignes brutes, publiees, rejetees et ecart
--
-- Le brut est lu par la vue v_raw_logs (en-tete CSV ecarte). Une journee en quarantaine
-- apparait avec published_rows = 0 et un ecart egal a ses lignes non rejetees.
-- Attendu sur le jeu Docker : 10 000 lignes par jour, ecart 0 sur les 90 jours.

USE ${DB};
SET hive.auto.convert.join=false;

SELECT
  r.event_date,
  r.raw_rows,
  COALESCE(e.published_rows, 0) AS published_rows,
  COALESCE(j.rejected_rows, 0) AS rejected_rows,
  r.raw_rows - COALESCE(e.published_rows, 0) - COALESCE(j.rejected_rows, 0) AS ecart
FROM (
  SELECT CAST(concat(year, '-', month, '-', day) AS DATE) AS event_date, COUNT(*) AS raw_rows
  FROM v_raw_logs
  GROUP BY year, month, day
) r
LEFT JOIN (
  SELECT event_date, COUNT(*) AS published_rows FROM events GROUP BY event_date
) e ON e.event_date = r.event_date
LEFT JOIN (
  SELECT event_date, COUNT(*) AS rejected_rows FROM audit_rejects GROUP BY event_date
) j ON j.event_date = r.event_date
ORDER BY r.event_date;

-- Synthese par mois et par environnement (75 % de prod : perimetre des indicateurs SLA)
SELECT
  substr(CAST(event_date AS STRING), 1, 7) AS event_month,
  COUNT(DISTINCT event_date) AS days,
  COUNT(*) AS events,
  SUM(CASE WHEN environment = 'prod' THEN 1 ELSE 0 END) AS prod_events,
  ROUND(100 * SUM(CASE WHEN environment = 'prod' THEN 1 ELSE 0 END) / COUNT(*), 1) AS prod_pct,
  COUNT(DISTINCT app_id) AS apps
FROM events
GROUP BY substr(CAST(event_date AS STRING), 1, 7)
ORDER BY event_month;

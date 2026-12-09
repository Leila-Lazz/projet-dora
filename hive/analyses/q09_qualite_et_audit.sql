-- Q09 - Qualite et audit : regles declenchees, quality gate, controles fichier, derniere execution
--
-- Tout ce qui permet d'expliquer une execution est interrogeable en SQL : catalogue des regles,
-- violations par jour, rejets, controles d'en-tete / reconciliation / rejeu, etapes Spark.

USE ${DB};

-- Violations par regle sur toute la periode (catalogue audit_dq_rules)
SELECT
  rule_id,
  MAX(level) AS level,
  SUM(violations) AS violations,
  ROUND(100 * SUM(violations) / SUM(rows_checked), 2) AS violation_pct,
  COUNT(CASE WHEN violations > 0 THEN 1 END) AS days_with_violations
FROM audit_dq_results
GROUP BY rule_id
ORDER BY rule_id;

-- Signification des codes (dq_flags de events, reject_reason de audit_rejects)
SELECT rule_id, level, description FROM audit_dq_rules ORDER BY rule_id;

-- Quality gate : journees publiees ou mises en quarantaine
SELECT gate_status, COUNT(DISTINCT event_date) AS days, MAX(reject_ratio) AS max_reject_ratio
FROM audit_dq_results
GROUP BY gate_status;

-- Rejets par regle (vide si les donnees sont propres : voir le bac a sable)
SELECT event_date, reject_reason, COUNT(*) AS rejected_rows
FROM audit_rejects
GROUP BY event_date, reject_reason
ORDER BY event_date, reject_reason;

-- Controles au niveau fichier et journee
SELECT check_name, status, COUNT(*) AS checks
FROM audit_file_checks
GROUP BY check_name, status
ORDER BY check_name, status;

-- Etapes de la derniere execution Spark
SELECT run_id, step, scope, status, duration_s, substr(metrics_json, 1, 120) AS metrics
FROM audit_runs
WHERE run_id IN (SELECT MAX(run_id) FROM audit_runs)
ORDER BY started_at;

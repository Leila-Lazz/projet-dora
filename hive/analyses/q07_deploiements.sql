-- Q07 - Impact des deploiements et indicateurs de livraison par equipe
--
-- Verdict par test de difference de deux proportions (taux de 5xx avant / apres, fenetres
-- de window_hours heures autour de deployed_at) : REGRESSION si z >= seuil (conf/vigie.json).

USE ${DB};

SELECT strategy, verdict, COUNT(*) AS deployments,
       ROUND(AVG(delta_error_pts), 2) AS avg_delta_error_pts,
       MAX(ABS(z_score)) AS max_abs_z
FROM deployment_impact
GROUP BY strategy, verdict
ORDER BY strategy, verdict;

-- Les 5 deploiements les plus proches du seuil
SELECT deployment_id, app_id, deployed_at, strategy, n_before, n_after,
       error_rate_before, error_rate_after, delta_error_pts, delta_p95_ms, z_score, verdict
FROM deployment_impact
ORDER BY ABS(z_score) DESC
LIMIT 5;

-- Indicateurs de livraison (frequence, taux d'echec des changements, MTTR)
SELECT team_name, period_days, deployments, deploys_per_week, failed_changes,
       change_failure_rate, incidents, major_incidents, mttr_minutes, incident_cost_eur
FROM team_delivery_metrics
ORDER BY team_name;

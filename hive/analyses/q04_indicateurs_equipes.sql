-- Q04 - Indicateurs par equipe : disponibilite, degradations, cout indicatif, incidents, livraison
--
-- Le cout indicatif valorise chaque heure degradee au cout horaire du budget run de l'equipe
-- (run_budget / 8 760). Le referentiel budgetaire ne contient que 2026 : il est aussi applique
-- a decembre 2025 (colonne budget_year).

USE ${DB};

SELECT
  team_name,
  availability_pct,
  ROUND(100 * breach_rate, 1) AS breach_pct,
  degraded_hours,
  critical_hours,
  degraded_cost_eur,
  worst_burn_rate,
  unique_incidents,
  major_incidents,
  mttr_minutes,
  deployments,
  change_failure_rate
FROM v_team_dashboard
ORDER BY availability_pct;

-- Cout des degradations rapporte au budget run mensuel de l'equipe
SELECT
  team_name,
  event_month,
  MAX(budget_year) AS budget_year,
  SUM(degraded_hours) AS degraded_hours,
  ROUND(SUM(degraded_cost_eur), 2) AS degraded_cost_eur,
  ROUND(MAX(run_budget) / 12, 0) AS run_budget_month,
  ROUND(100 * SUM(degraded_cost_eur) / (MAX(run_budget) / 12), 2) AS share_of_month_pct
FROM team_daily_kpi
GROUP BY team_name, event_month
ORDER BY team_name, event_month;

-- Total sur la periode
SELECT ROUND(SUM(degraded_cost_eur), 0) AS total_degraded_cost_eur,
       SUM(degraded_hours) AS total_degraded_hours
FROM team_daily_kpi;

-- Zone reference : les 6 referentiels fournis (CSV avec en-tete, quelques dizaines de lignes).
-- Memes types que les schemas Spark (spark/vigie/contracts.py).

USE ${DB};

CREATE EXTERNAL TABLE IF NOT EXISTS ref_applications (
  app_id          STRING,
  app_name        STRING,
  team_id         STRING,
  criticality     STRING,
  runtime         STRING,
  tier            STRING,
  primary_region  STRING
)
COMMENT 'Referentiel des applications (equipe proprietaire, criticite, tier)'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' NULL DEFINED AS ''
STORED AS TEXTFILE
LOCATION '${BASE}/reference/applications'
TBLPROPERTIES ('skip.header.line.count' = '1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_teams (
  team_id    STRING,
  team_name  STRING,
  domain     STRING,
  location   STRING
)
COMMENT 'Referentiel des equipes responsables'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' NULL DEFINED AS ''
STORED AS TEXTFILE
LOCATION '${BASE}/reference/teams'
TBLPROPERTIES ('skip.header.line.count' = '1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_team_budgets (
  team_id            STRING,
  budget_year        INT,
  currency           STRING,
  annual_budget      BIGINT,
  cloud_budget       BIGINT,
  run_budget         BIGINT,
  compliance_budget  BIGINT,
  run_budget_ratio   DOUBLE,
  budget_domain      STRING
)
COMMENT 'Referentiel budgetaire par equipe et par annee'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' NULL DEFINED AS ''
STORED AS TEXTFILE
LOCATION '${BASE}/reference/team_budgets'
TBLPROPERTIES ('skip.header.line.count' = '1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_services (
  service_name  STRING,
  app_id        STRING,
  endpoint      STRING,
  audience      STRING,
  criticality   STRING
)
COMMENT 'Referentiel des services et endpoints'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' NULL DEFINED AS ''
STORED AS TEXTFILE
LOCATION '${BASE}/reference/services'
TBLPROPERTIES ('skip.header.line.count' = '1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_sla_contracts (
  app_id               STRING,
  sla_ms               INT,
  availability_target  DOUBLE,
  rto_minutes          INT,
  rpo_minutes          INT
)
COMMENT 'Objectifs SLA de latence, disponibilite, RTO et RPO par application'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' NULL DEFINED AS ''
STORED AS TEXTFILE
LOCATION '${BASE}/reference/sla_contracts'
TBLPROPERTIES ('skip.header.line.count' = '1');

-- deployed_at est au format 'yyyy-MM-ddTHH:mm:ss' : on le declare comme un format
-- TIMESTAMP accepte par le SerDe pour obtenir directement une colonne TIMESTAMP.
CREATE EXTERNAL TABLE IF NOT EXISTS ref_deployments (
  deployment_id  STRING,
  app_id         STRING,
  build_version  STRING,
  deployed_at    TIMESTAMP,
  strategy       STRING
)
COMMENT 'Referentiel des deploiements (version, date de mise en production, strategie)'
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES (
  'field.delim' = ',',
  'serialization.null.format' = '',
  'timestamp.formats' = 'yyyy-MM-dd\'T\'HH:mm:ss'
)
STORED AS TEXTFILE
LOCATION '${BASE}/reference/deployments'
TBLPROPERTIES ('skip.header.line.count' = '1');

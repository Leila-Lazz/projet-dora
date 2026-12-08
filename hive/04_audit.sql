-- Zone audit : tout ce qui permet d'expliquer une execution.
--   manifeste d'ingestion (CSV, scripts/01_ingest_raw.sh)
--   rejets, resultats qualite, catalogue des regles, controles fichier,
--   etapes et fichiers produits par execution, empreintes de journee (Parquet, Spark)
--   controles Hive / HDFS / HBase (CSV, scripts/05_verify.sh)

USE ${DB};

CREATE EXTERNAL TABLE IF NOT EXISTS audit_ingestion_manifest (
  rel_path     STRING COMMENT 'chemin du fichier sous le data lake',
  size_bytes   BIGINT,
  line_count   BIGINT COMMENT 'lignes du fichier, en-tete compris',
  md5          STRING,
  ingested_at  STRING
)
COMMENT 'Manifeste de chaque depot dans raw : taille, lignes et md5 par fichier'
PARTITIONED BY (ingest_date STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' NULL DEFINED AS ''
STORED AS TEXTFILE
LOCATION '${BASE}/audit/ingestion'
TBLPROPERTIES ('skip.header.line.count' = '1');

CREATE EXTERNAL TABLE IF NOT EXISTS audit_rejects (
  run_id           STRING,
  reject_reason    STRING COMMENT 'premiere regle REJECT violee',
  reject_rules     STRING COMMENT 'toutes les regles REJECT violees, separees par des virgules',
  event_id         STRING,
  app_id           STRING,
  source_rel_path  STRING COMMENT 'fichier raw d origine',
  raw_record       STRING COMMENT 'ligne brute illisible ou reconstitution JSON des champs lus'
)
COMMENT 'Lignes ecartees par les regles REJECT (event_date = date du dossier raw)'
PARTITIONED BY (event_date DATE)
STORED AS PARQUET
LOCATION '${BASE}/audit/rejects';

CREATE EXTERNAL TABLE IF NOT EXISTS audit_dq_results (
  rule_id         STRING,
  level           STRING,
  rows_checked    BIGINT,
  rows_rejected   BIGINT,
  violations      BIGINT,
  violation_rate  DOUBLE,
  reject_ratio    DOUBLE,
  gate_status     STRING COMMENT 'PUBLISHED / QUARANTINED (reject_ratio > max_reject_ratio)',
  run_id          STRING
)
COMMENT 'Violations par regle et par journee, statut du quality gate'
PARTITIONED BY (event_date DATE)
STORED AS PARQUET
LOCATION '${BASE}/audit/dq_results';

CREATE EXTERNAL TABLE IF NOT EXISTS audit_dq_rules (
  rule_id      STRING,
  level        STRING COMMENT 'REJECT ou FLAG',
  description  STRING
)
COMMENT 'Catalogue des regles qualite (signification des codes de dq_flags)'
STORED AS PARQUET
LOCATION '${BASE}/audit/dq_rules';

CREATE EXTERNAL TABLE IF NOT EXISTS audit_file_checks (
  check_name   STRING COMMENT 'HEADER_CONTRACT / RECONCILIATION / REPLAY_DETECTION',
  rel_path     STRING,
  expected     BIGINT,
  observed     BIGINT,
  status       STRING,
  detail       STRING,
  run_id       STRING,
  scope_month  STRING
)
COMMENT 'Controles au niveau fichier et journee (journal en ajout)'
PARTITIONED BY (run_date STRING)
STORED AS PARQUET
LOCATION '${BASE}/audit/file_checks';

CREATE EXTERNAL TABLE IF NOT EXISTS audit_runs (
  run_id        STRING,
  step          STRING,
  scope         STRING,
  status        STRING COMMENT 'SUCCESS / WARNING / FAILED',
  started_at    STRING,
  ended_at      STRING,
  duration_s    DOUBLE,
  metrics_json  STRING,
  message       STRING
)
COMMENT 'Une ligne par etape de chaque execution Spark'
PARTITIONED BY (run_date STRING)
STORED AS PARQUET
LOCATION '${BASE}/audit/runs';

CREATE EXTERNAL TABLE IF NOT EXISTS audit_outputs (
  run_id          STRING,
  dataset         STRING,
  partition_spec  STRING,
  path            STRING,
  file_count      BIGINT,
  size_bytes      BIGINT
)
COMMENT 'Inventaire des fichiers produits par partition et par execution'
PARTITIONED BY (run_date STRING)
STORED AS PARQUET
LOCATION '${BASE}/audit/outputs';

CREATE EXTERNAL TABLE IF NOT EXISTS audit_day_fingerprints (
  event_date   DATE,
  fingerprint  STRING,
  replay_of    STRING COMMENT 'journee d origine si la journee est un rejeu, sinon NULL',
  run_id       STRING
)
COMMENT 'Empreinte de contenu de chaque journee (detection des rejeux)'
STORED AS PARQUET
LOCATION '${BASE}/audit/day_fingerprints';

CREATE EXTERNAL TABLE IF NOT EXISTS audit_hive_checks (
  check_ts    STRING,
  check_name  STRING,
  target      STRING,
  expected    STRING,
  observed    STRING,
  status      STRING COMMENT 'OK / KO',
  detail      STRING
)
COMMENT 'Controles de coherence ecrits par scripts/05_verify.sh'
PARTITIONED BY (check_date STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' NULL DEFINED AS ''
STORED AS TEXTFILE
LOCATION '${BASE}/audit/hive_checks';
-- Fichiers ecrits sans en-tete : skip.header.line.count n'est pas respecte par les jobs
-- MapReduce de l'image (CombineHiveInputFormat), un en-tete serait compte comme un controle.

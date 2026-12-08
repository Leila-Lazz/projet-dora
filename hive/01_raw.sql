-- Zone raw : logs applicatifs CSV tels que deposes, partitionnes year / month / day.
--
-- Table typee mais fidele au fichier : event_ts reste une chaine car le format
-- 'yyyy-MM-ddTHH:mm:ss' du fichier n'est pas le format TIMESTAMP de Hive. La vue
-- v_raw_logs (06_views.sql) le convertit. Une chaine vide est lue comme NULL.
-- Les partitions sont en STRING : les dossiers s'appellent month=01, day=05 et le zero
-- initial doit etre conserve pour correspondre exactement au chemin HDFS.

USE ${DB};

CREATE EXTERNAL TABLE IF NOT EXISTS raw_application_logs (
  event_id          STRING,
  event_ts          STRING,
  event_date        DATE,
  event_hour        INT,
  app_id            STRING,
  team_id           STRING,
  service_name      STRING,
  environment       STRING,
  region            STRING,
  endpoint          STRING,
  event_type        STRING,
  severity          STRING,
  status_code       INT,
  response_time_ms  INT,
  bytes_in          BIGINT,
  bytes_out         BIGINT,
  request_id        STRING,
  trace_id          STRING,
  session_id        STRING,
  user_type         STRING,
  channel           STRING,
  dependency        STRING,
  deployment_id     STRING,
  build_version     STRING,
  host              STRING,
  pod_name          STRING,
  retry_count       INT,
  error_code        STRING,
  is_sla_breach     BOOLEAN,
  message           STRING
)
COMMENT 'Logs bruts (zone raw, ajout seul) - un fichier CSV par jour'
PARTITIONED BY (year STRING, month STRING, day STRING)
ROW FORMAT DELIMITED
  FIELDS TERMINATED BY ','
  NULL DEFINED AS ''
STORED AS TEXTFILE
LOCATION '${BASE}/raw/application_logs'
TBLPROPERTIES ('skip.header.line.count' = '1');

-- Synchronisation des partitions Hive avec les dossiers HDFS.
--
-- Les partitions sont creees par Spark (events, agregats, audit) ou par les scripts
-- (raw, manifeste, controles) directement dans HDFS : le metastore ne les connait pas.
-- MSCK REPAIR ... SYNC PARTITIONS ajoute les dossiers nouveaux ET retire les partitions
-- dont le dossier a disparu (ADD seul laisserait des partitions fantomes apres un reset).
-- La commande est idempotente : on peut la relancer apres chaque execution Spark.
-- scripts/05_verify.sh compare ensuite SHOW PARTITIONS a la liste des dossiers HDFS.

USE ${DB};

MSCK REPAIR TABLE raw_application_logs SYNC PARTITIONS;

MSCK REPAIR TABLE events SYNC PARTITIONS;
MSCK REPAIR TABLE app_hourly_health SYNC PARTITIONS;
MSCK REPAIR TABLE app_daily_kpi SYNC PARTITIONS;
MSCK REPAIR TABLE team_daily_kpi SYNC PARTITIONS;
MSCK REPAIR TABLE incidents SYNC PARTITIONS;

MSCK REPAIR TABLE audit_ingestion_manifest SYNC PARTITIONS;
MSCK REPAIR TABLE audit_rejects SYNC PARTITIONS;
MSCK REPAIR TABLE audit_dq_results SYNC PARTITIONS;
MSCK REPAIR TABLE audit_file_checks SYNC PARTITIONS;
MSCK REPAIR TABLE audit_runs SYNC PARTITIONS;
MSCK REPAIR TABLE audit_outputs SYNC PARTITIONS;
MSCK REPAIR TABLE audit_hive_checks SYNC PARTITIONS;

-- Q08 - Stockage : taille raw / processed, fichiers par partition, journees distinctes
--
-- audit_outputs est ecrit par Spark a chaque execution (inventaire des fichiers produits) :
-- on lit la derniere execution. Un fichier par partition = pas de "small files".

USE ${DB};
SET hive.auto.convert.join=false;

-- Zone raw d'apres le dernier manifeste d'ingestion (la ligne d'en-tete est ecartee)
SELECT
  ingest_date,
  COUNT(*) AS raw_files,
  SUM(line_count - 1) AS raw_rows,
  ROUND(SUM(size_bytes) / 1048576, 1) AS raw_mb
FROM audit_ingestion_manifest
WHERE rel_path <> 'rel_path'
  AND ingest_date IN (SELECT MAX(ingest_date) FROM audit_ingestion_manifest)
GROUP BY ingest_date;

-- Zone processed : partitions, fichiers et taille par jeu de donnees (derniere execution)
SELECT
  dataset,
  COUNT(*) AS partitions,
  SUM(file_count) AS files,
  ROUND(SUM(size_bytes) / 1048576, 2) AS size_mb,
  ROUND(SUM(size_bytes) / SUM(file_count) / 1048576, 2) AS avg_file_mb,
  MAX(file_count) AS max_files_per_partition
FROM audit_outputs
WHERE run_id IN (SELECT MAX(run_id) FROM audit_outputs)
GROUP BY dataset
ORDER BY size_mb DESC;

-- Journees reellement distinctes : empreinte de contenu identique = journee rejouee
SELECT
  COUNT(*) AS days,
  COUNT(DISTINCT fingerprint) AS distinct_days,
  SUM(CASE WHEN replay_of IS NOT NULL THEN 1 ELSE 0 END) AS replayed_days
FROM audit_day_fingerprints;

-- Journee d'origine la plus rejouee
SELECT replay_of AS original_day, COUNT(*) AS replays,
       concat_ws(' ', sort_array(collect_list(CAST(event_date AS STRING)))) AS replayed_on
FROM audit_day_fingerprints
WHERE replay_of IS NOT NULL
GROUP BY replay_of
ORDER BY replays DESC, original_day
LIMIT 5;

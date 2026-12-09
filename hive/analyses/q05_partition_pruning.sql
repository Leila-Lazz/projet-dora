-- Q05 - Requete filtree par partition contre requete non filtree (partition pruning)
--
-- EXPLAIN DEPENDENCY liste les partitions que Hive va lire (input_partitions).
--   filtre sur la colonne de partition event_date       -> 1 partition lue
--   meme filtre exprime sur event_ts (colonne ordinaire) -> les 90 partitions sont lues
-- Les deux requetes renvoient le meme nombre de lignes : seule la quantite lue change.
-- scripts/03_hive.sh affiche sous chaque EXPLAIN le nombre de partitions lues.

-- la sortie JSON d'EXPLAIN DEPENDENCY est longue : on evite sa troncature par beeline
!set maxWidth 200000
!set maxColumnWidth 200000

USE ${DB};

-- 1. Filtre sur la partition : un seul dossier event_date=2026-01-15
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM events WHERE event_date = '2026-01-15';

-- 2. Filtre equivalent sur une colonne ordinaire : tous les dossiers
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM events WHERE to_date(event_ts) = '2026-01-15';

-- 3. Meme resultat dans les deux cas
SELECT 'filtre partition' AS requete, COUNT(*) AS lignes FROM events WHERE event_date = '2026-01-15'
UNION ALL
SELECT 'filtre colonne', COUNT(*) FROM events WHERE to_date(event_ts) = '2026-01-15';

-- 4. Sur la zone raw : year / month / day sont des partitions, event_date est une colonne
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM v_raw_logs WHERE year = '2026' AND month = '01' AND day = '15';

-- 5. Filtre par application sans nouvelle partition : les lignes sont triees par app_id dans
--    chaque fichier, Parquet saute les blocs (row groups) dont le min/max exclut la valeur.
SELECT app_id, COUNT(*) AS events, ROUND(AVG(response_time_ms), 1) AS avg_rt_ms
FROM events
WHERE event_date = '2026-01-15' AND app_id = 'payment-api'
GROUP BY app_id;

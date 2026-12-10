# 6. Démonstration live (10 minutes)

**À préparer avant la séance** (la chaîne complète prend plusieurs minutes dans le conteneur) :

```bash
docker exec -it --user hadoop tp-hadoop bash
cd ~/projet-dora
./scripts/run_all.sh ~/datalake08          # la veille ou 15 min avant
./scripts/demo_sandbox.sh ~/datalake08     # bac a sable pret pour la partie qualite
```

`~/datalake08` est le dossier `tp/08-dora-industrialisation/datalake` du dépôt du cours, copié
dans le conteneur (`docs/07_execution_docker.md`). Si les données sont déjà dans HDFS et Spark
déjà passé, il suffit de lancer `03_hive.sh`, `04_hbase.sh` puis `05_verify.sh`.

Avant de commencer : `./scripts/00_check_env.sh` doit afficher `ok` pour HiveServer2 (il met
plusieurs minutes à démarrer après le conteneur) et Docker Desktop doit avoir au moins 5 à 6 Go
de mémoire (Settings › Resources).

Garder 4 terminaux ouverts : `bash` (HDFS / Spark), `beeline`, `hbase shell`, et l'UI YARN
(http://localhost:8088) dans le navigateur.

Connexion beeline utilisée plus bas :

```bash
beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n hadoop
```

---

### 0:00 – 1:00 · Le problème et l'architecture (Leila)

Montrer le schéma de `docs/01_architecture.md`. Message : 4 zones, raw jamais modifié, chaque
composant à sa place (Spark transforme, Hive analyse, HBase répond à une clé).

### 1:00 – 2:30 · Data lake et raw protégé (Leila)

```bash
hdfs dfs -ls /user/hadoop/datalake
hdfs dfs -ls /user/hadoop/datalake/raw/application_logs/year=2026/month=01 | head -5
hdfs dfs -cat /user/hadoop/datalake/audit/ingestion/ingest_date=*/manifest.csv | head -3
hdfs dfs -ls /user/hadoop/datalake/raw/.snapshot
```

Message : le manifeste donne le md5 de chaque fichier déposé. `05_verify.sh` recalcule ces md5
après traitement et trouve 90/90 identiques.

### 2:30 – 4:30 · Spark : rejeu ciblé et résumé d'exécution (Leila)

Relancer **une seule journée** en direct (environ 1 min) :

```bash
./scripts/02_run_spark.sh --from 2026-01-15 --to 2026-01-15 --steps refine
```

Pendant que ça tourne : ouvrir l'application `vigie-dora` dans YARN.
À la fin, commenter le `RESUME D'EXECUTION` (lignes lues, flags, rejeu détecté : `replayed_dates: 1`),
puis :

```bash
hdfs dfs -ls /user/hadoop/datalake/processed/events/event_date=2026-01-15   # 1 seul fichier
hdfs dfs -ls /user/hadoop/datalake/processed/events/event_date=2026-01-14   # date non touchee
hdfs dfs -ls /user/hadoop/datalake/audit/run_reports | tail -2
```

Message : écrasement dynamique de la partition, un fichier par jour, trace JSON de chaque exécution.

### 4:30 – 6:00 · Qualité : bac à sable (Leila)

```sql
USE dora_vigie_hadoop_sandbox;
SELECT event_date, reject_reason, COUNT(*) FROM audit_rejects GROUP BY event_date, reject_reason;
SELECT DISTINCT event_date, reject_ratio, gate_status FROM audit_dq_results;
SELECT check_name, rel_path, status FROM audit_file_checks WHERE status = 'REFUSED';
```

Message : 9 règles de rejet déclenchées, journée à 20 % mise en quarantaine, fichier à en-tête
inversé refusé.

Puis sur les vraies données :

```sql
USE dora_vigie_hadoop;
SELECT * FROM v_quality_by_day WHERE event_date BETWEEN '2026-01-09' AND '2026-01-12';
```

Message : **59 journées sur 90 sont des rejeux**, une découverte qui a changé notre façon de compter
les incidents.

### 6:00 – 8:00 · Hive : partitions et analyses (Hadi)

```sql
EXPLAIN DEPENDENCY SELECT COUNT(*) FROM events WHERE event_date = '2026-01-15';
EXPLAIN DEPENDENCY SELECT COUNT(*) FROM events WHERE to_date(event_ts) = '2026-01-15';
SELECT * FROM v_team_dashboard ORDER BY availability_pct;
SELECT dora_class, COUNT(*), SUM(CASE WHEN day_replay_of IS NULL THEN 1 ELSE 0 END) FROM incidents GROUP BY dora_class;
SELECT * FROM v_app_latest_health;   -- a comparer avec le scan HBase de la partie suivante
```

Message : 1 partition lue au lieu de 90. Disponibilité de 92 % pour une cible de 99 % : les contrats
sont mal calibrés. 40 incidents détectés, dont 13 uniques.

### 8:00 – 9:30 · HBase : accès rapides (Hadi)

Dans `hbase shell`, coller les fonctions d'aide de `hbase/02_demo_queries.rb`, puis :

```ruby
get 'vigie:incident', 'INC-20251201-0856-payment-api'
put 'vigie:incident', 'INC-20251201-0856-payment-api', 'i:status', 'QUALIFIE'
get 'vigie:incident', 'INC-20251201-0856-payment-api', {COLUMN => 'i:status', VERSIONS => 5}
scan 'vigie:app_health', {ROWPREFIXFILTER => 'payment-api#', LIMIT => 1}
scan 'vigie:sla_feed', {LIMIT => 5}
get 'vigie:request_idx', vigie_request_key('req-20260228-00002061')
```

Message : RowKey inversée (la ligne la plus récente sort en premier), clé salée contre le hotspot,
lien `hdfs_partition` vers le Parquet. HBase contient 10,9 lignes pour 100 événements.

### 9:30 – 10:00 · Conclusion (Leila et Hadi)

```bash
hdfs dfs -cat /user/hadoop/datalake/audit/hive_checks/check_date=*/checks_*.csv | tail -12
```

Tous les contrôles sont OK. Trois choses à retenir : raw prouvé intact, données douteuses signalées
plutôt que perdues, chiffres interprétés avec prudence (jeu synthétique, rejeux).

---

## Questions probables et éléments de réponse

| Question | Réponse courte |
|---|---|
| Pourquoi pas de partition par `app_id` ? | 1 080 fichiers de 75 Ko. On trie les lignes par `app_id` dans chaque fichier, et les statistiques Parquet font le reste. |
| Pourquoi Parquet et pas ORC ? | Compatibilité vérifiée avec le Hive 4.0.1 du cours, lecture native par Spark, compression ÷ 3,6. |
| Que se passe-t-il si on relance tout ? | Mêmes résultats. Le raw n'est pas modifié (ajout seul), processed est réécrit partition par partition, l'audit garde les deux exécutions. |
| Pourquoi garder les journées rejouées ? | Le volume journalier reste juste et c'est un choix configurable (`replay_policy`). On les marque, et elles ne comptent pas dans les incidents. |
| Comment HBase évite le hotspot sur `request_id` ? | Sel = `crc32(request_id) mod 16` en préfixe, 16 régions pré-découpées, sel recalculé à la lecture. |
| Pourquoi un `BufferedMutator` plutôt que des `put` dans le shell ? | 71 619 `put` un par un prennent plusieurs minutes. Le mutator envoie les écritures par lots. |
| Que manque-t-il ? | Le temps réel (streaming), un index secondaire par équipe dans HBase, et un vrai horodatage de résolution des incidents pour le MTTR. |

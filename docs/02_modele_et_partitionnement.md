# 2. Schémas, partitionnement, formats et performance

## 2.1 Schémas

Aucune lecture n'utilise `inferSchema`. Les types sont déclarés une seule fois dans
`spark/vigie/contracts.py`. Deux raisons à ce choix :

- l'inférence oblige Spark à lire les données une fois de plus avant de les traiter ;
- elle peut changer de type sans prévenir (un `status_code` vide devient une chaîne, par exemple).

### Logs applicatifs (30 colonnes)

| Colonne | Type | Obligatoire | Remarque |
|---|---|---|---|
| event_id | string | oui | UUID, clé de déduplication (R09) |
| event_ts | timestamp | oui | format `yyyy-MM-dd'T'HH:mm:ss`, UTC |
| event_date | date | oui | doit être égal à la date du dossier et de `event_ts` (R03) |
| event_hour | int | oui | doit être égal à l'heure de `event_ts` (R03) |
| app_id | string | oui | doit exister dans le référentiel applications (R06) |
| team_id | string | oui | doit être l'équipe propriétaire de l'application (R07) |
| environment | string | oui | prod, preprod ou dev (R08) |
| severity | string | oui | DEBUG à FATAL (R08) |
| status_code | int | oui | 100 à 599 (R04) |
| response_time_ms | int | oui | ≥ 0 et ≤ 120 000 (R05) |
| request_id | string | oui | clé de l'index HBase des requêtes |
| bytes_in, bytes_out | bigint | non | ≥ 0 |
| retry_count | int | non | ≥ 0 |
| is_sla_breach | boolean | non | recalculé et comparé (F05) |
| error_code | string | non | une chaîne vide devient NULL |
| autres (service, region, endpoint, trace, session, dependency, deployment, host, pod, message...) | string | non | |

Les champs obligatoires sont ceux sans lesquels on ne peut ni placer l'événement dans le temps,
ni l'attribuer à une application et une équipe, ni calculer un indicateur.

### Référentiels

Chaque référentiel a son propre schéma (montants en `bigint`, ratios en `double`, `deployed_at` en
`timestamp`). Ils font moins de 50 lignes et sont mis en cache pendant toute l'exécution.

### Colonnes ajoutées à `processed/events`

`app_name, team_name, team_domain, criticality, tier, primary_region, sla_ms, deploy_strategy,
deployed_at` (référentiels), `is_prod, is_5xx, is_4xx, latency_ratio, sla_breach,
minutes_since_deploy` (dérivées), `dq_flags` (codes des règles FLAG) et `run_id` (exécution).

## 2.2 Partitionnement

Le choix dépend du volume par partition. On a mesuré sur le jeu Docker :

| Table | Lignes / jour | Partition retenue | Fichiers obtenus | Pourquoi |
|---|---|---|---|---|
| raw (fourni) | 10 000 | year / month / day | 90 | Organisation imposée, conservée |
| `events` | 10 000 | `event_date` | 90 (0,9 Mo chacun) | Presque toutes les requêtes filtrent sur une date. Un fichier par jour reste d'une taille correcte. |
| `app_hourly_health` | 288 | `event_month` | 3 | Avec une partition par jour, on aurait 90 fichiers de 8 Ko |
| `app_daily_kpi` | 12 | `event_month` | 3 | idem |
| `team_daily_kpi` | 6 | `event_month` | 3 | idem |
| `incidents` | < 1 | `event_month` | 3 | idem |
| `deployment_impact`, `team_delivery_metrics` | - | aucune | 1 | 48 et 6 lignes |

### Alternative écartée : `event_date` + `app_id` pour les événements

Le TP 05 partitionnait par date et par application. Sur ce jeu, cela donnerait
90 × 12 = **1 080 dossiers de ~830 lignes (≈ 75 Ko)**. On aurait beaucoup de petits fichiers, une
charge inutile sur le NameNode et plus de tâches Spark et de mappers Hive, sans gain réel.

On obtient quand même un filtrage efficace par application : à l'intérieur de chaque fichier
journalier, les lignes sont **triées par `app_id` puis `event_ts`**
(`sortWithinPartitions`). Parquet garde le min et le max de chaque colonne par bloc (row group).
Un filtre `app_id = 'payment-api'` permet donc de sauter les blocs qui ne contiennent pas cette
application (predicate pushdown), sans multiplier les dossiers.

Pour filtrer par équipe ou par application sur une longue période, il vaut mieux interroger les
tables agrégées (`app_daily_kpi`, `team_daily_kpi`) : quelques Ko par mois.

### Sur le cluster (30 jours × 50 000 événements)

Une journée pèse environ 4,5 Mo en Parquet. Le schéma reste donc le même : 1 fichier par jour.
L'option `maxRecordsPerFile` (500 000 lignes, dans `conf/vigie.json`) découpe automatiquement un
jour devenu trop gros. On n'aurait besoin d'ajouter `team_id` à la partition qu'au-delà de plusieurs
centaines de Mo par jour.

## 2.3 Format de sortie : Parquet (snappy)

| Critère | Parquet | ORC |
|---|---|---|
| Lecture par Spark | natif, vectorisé | natif |
| Lecture par Hive 4.0.1 de l'image du cours | fonctionne | le TP 06 signale des erreurs ORC/protobuf sur des fichiers écrits par Spark |
| Compression mesurée | 294 Mo CSV → 82 Mo (÷ 3,6) | non testé |

On a choisi Parquet pour la compatibilité avérée avec le Hive du cours. Les tables Hive lisent les
colonnes Parquet **par nom** : l'ordre des colonnes dans le DDL n'a pas d'importance, et ajouter une
colonne en fin de schéma ne casse pas les anciennes partitions.

## 2.4 Nombre de fichiers et partitions Spark

| Mécanisme | Effet |
|---|---|
| `repartition(col_partition)` avant l'écriture | toutes les lignes d'une même date dans la même tâche → **1 fichier par partition** |
| `maxRecordsPerFile` | plafonne la taille d'un fichier quand le volume augmente |
| `spark.sql.shuffle.partitions` = 8 (Docker) / 48 (cluster) | la valeur par défaut (200) produirait 200 tâches presque vides pour 10 000 lignes par jour |
| AQE (Spark 3.5, actif par défaut) | regroupe les partitions de shuffle trop petites |
| `broadcast` des 5 référentiels | les jointures se font sans shuffle des 900 000 événements |
| `persist(MEMORY_AND_DISK)` du lot classifié | lu 4 fois (événements, rejets, résultats qualité, réconciliation) mais calculé une seule fois depuis le CSV |
| Aucune UDF Python | tout reste dans le moteur JVM (pas d'aller-retour vers Python) |
| `partitionOverwriteMode=dynamic` | un rejeu ne réécrit que les partitions concernées |

L'inventaire des fichiers produits (nombre, taille par partition) est écrit à chaque exécution dans
`audit/outputs`. La requête `q08` et le script `05_verify.sh` le contrôlent.

## 2.5 Hive : tables et partitions

- Toutes les tables sont `EXTERNAL` : supprimer une table ne supprime aucun fichier.
- Le raw est exposé en CSV typé (chaîne vide = NULL), avec une vue `v_raw_logs` qui convertit
  `event_ts` en `TIMESTAMP` et écarte la ligne d'en-tête.
- Les colonnes de partition `event_date` sont déclarées en `DATE`, les autres (`event_month`,
  `run_date`, `year/month/day`) en `STRING` pour garder le zéro initial des dossiers (`month=01`).
- Les partitions sont synchronisées par `MSCK REPAIR TABLE ... SYNC PARTITIONS` (ajout et
  suppression), qu'on peut relancer autant de fois qu'on veut.
- `05_verify.sh` compare `SHOW PARTITIONS` à la liste des dossiers HDFS pour 5 tables.

### Deux contraintes du Hive de l'image Docker, découvertes en l'exécutant

| Constat | Conséquence dans nos scripts |
|---|---|
| `skip.header.line.count` n'est pas respecté par `CombineHiveInputFormat`, le format d'entrée par défaut des jobs MapReduce : un `COUNT(*)` sur le raw compte une ligne de trop par fichier | `v_raw_logs` et la requête q01 filtrent `event_id <> 'event_id'` |
| HiveServer2 n'a que 512 Mo : la conversion automatique d'une jointure en map-join lance une tâche locale qui échoue (`MapredLocalTask`, code 1) | les vues de démonstration sont écrites sans jointure (`UNION ALL` puis `GROUP BY`, un seul job MapReduce) |

### Vues

| Vue | Usage |
|---|---|
| `v_raw_logs` | logs bruts typés, sans en-tête |
| `v_incidents_unique` | incidents hors journées rejouées (13) |
| `v_quality_by_day` | quality gate, violations et origine de chaque journée (originale ou rejeu) |
| `v_team_dashboard` | synthèse par équipe : disponibilité, dégradations, coût, incidents, livraison |
| `v_app_latest_health` | dernière heure connue par application : même question que l'accès HBase A2, mais Hive lit toute la table

Démonstration du pruning (`q05_partition_pruning.sql`) : `EXPLAIN DEPENDENCY` sur
`WHERE event_date = '2026-01-15'` ne liste **qu'une partition**. Le même filtre exprimé sur une
colonne ordinaire (`to_date(event_ts) = ...`) donne le même résultat, mais fait lire les
**90 partitions**.

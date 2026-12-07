# 4. Modèle HBase

On a conçu HBase à partir des questions qu'on lui pose, pas à partir des données : on part de la clé
que l'utilisateur connaît au moment de sa recherche. Tout ce qui sert à l'analyse reste dans HDFS et
Hive.

## 4.1 Cas d'accès retenus

| # | Question (exploitant, support, astreinte) | Clé connue | Type d'accès | Table |
|---|---|---|---|---|
| A1 | « Donne-moi la fiche de l'incident INC-20251201-0856-payment-api » | identifiant d'incident | `get` | `vigie:incident` |
| A2 | « Quel est le dernier état connu de payment-api ? » | application | `scan` préfixe, `LIMIT 1` | `vigie:app_health` |
| A3 | « Comment allait payment-api hier entre 18 h et 23 h ? » | application + période | `scan` de plage | `vigie:app_health` |
| A4 | « Quelles sont les dernières dégradations SLA, toutes applications ? » | aucune (les plus récentes) | `scan`, `LIMIT n` | `vigie:sla_feed` |
| A5 | « Un client signale l'échec de la requête req-20260228-00002061 » | request_id | `get` | `vigie:request_idx` |

## 4.2 Tables, RowKey et familles

### `vigie:incident` — 40 lignes

| Élément | Choix |
|---|---|
| RowKey | `INC-<AAAAMMJJ>-<HHMM>-<app_id>` : lisible, unique (deux rafales d'une même application ne peuvent pas commencer la même minute), c'est l'identifiant qu'on communique |
| Famille `i` (VERSIONS 5) | app_id, team_id, criticality, start_ts, end_ts, duration_min, error_count, requests_during, failure_ratio, customer_sessions, regions, top_dependency, top_error_code, top_pod, estimated_cost_eur, dora_class, criteria_met, status, day_replay_of |
| Famille `l` (VERSIONS 1) | events_partition (dossier HDFS des événements du jour), incidents_dataset, run_id |

Les 5 versions de la famille `i` gardent l'historique du statut : `A_QUALIFIER → QUALIFIE → CLOS`
(démonstration dans `02_demo_queries.rb`). La famille `l` est séparée parce qu'elle sert un autre
usage (les liens), est lue rarement et n'a pas besoin de versions.

### `vigie:app_health` — 25 920 lignes (12 applications × 2 160 heures)

| Élément | Choix |
|---|---|
| RowKey | `<app_id>#<9999999999 − epoch(heure)>` sur 10 chiffres |
| Famille `h` | hour_ts, health_status, requests, errors_5xx, error_rate, breach_rate, p95_rt_ms, sla_ms, availability_pct |
| Pré-découpage | `SPLITS ['d','m','p']` : 4 régions de 3 applications |

HBase trie les lignes par RowKey croissante. Avec un horodatage **inversé**, l'heure la plus récente
d'une application est la première ligne de son préfixe. A2 se résume alors à un
`scan ROWPREFIXFILTER 'payment-api#' LIMIT 1`, qui lit une seule ligne quelle que soit la taille de
l'historique. A3 est un scan entre deux clés calculées : on lit exactement les heures demandées.

Avec un horodatage dans l'ordre naturel, il faudrait parcourir tout l'historique de l'application
pour trouver sa dernière ligne.

### `vigie:sla_feed` — 850 lignes

| Élément | Choix |
|---|---|
| RowKey | `<9999999999 − epoch(heure)>#<app_id>` : le temps passe **avant** l'application |
| Contenu | uniquement les heures `DEGRADED` ou `CRITICAL` (850 sur 25 920) |
| Famille `s` (TTL 90 jours) | app_id, team_id, hour_ts, health_status, breach_rate, error_rate, p95_rt_ms, sla_ms |

C'est la même information que `app_health`, mais rangée pour une autre question : A4 porte sur
toutes les applications, il faut donc que le temps vienne en premier dans la clé. On a préféré cette
petite table dénormalisée (3 % des heures) à un scan complet de `app_health` filtré côté serveur. Le
TTL vide la table automatiquement au bout de 90 jours.

### `vigie:request_idx` — 71 619 lignes (requêtes 5xx)

| Élément | Choix |
|---|---|
| RowKey | `<sel 00..15>|<request_id>` avec sel = `crc32(request_id) mod 16` |
| Famille `r` (BLOOMFILTER ROW) | app_id, event_ts, environment, status_code, error_code, response_time_ms, dependency, trace_id, session_id, pod_name, **hdfs_partition** |
| Pré-découpage | 16 régions, une par valeur de sel |

`request_id` vaut `req-AAAAMMJJ-NNNNNNNN` : il **croît** dans le temps. Sans sel, toutes les écritures
d'une journée tomberaient dans la dernière région, c'est-à-dire sur un seul RegionServer (hotspot).
Le sel est calculé à partir de la clé elle-même : on peut le recalculer au moment de la lecture, et
un `get` reste donc un accès direct (`vigie_request_key` dans `02_demo_queries.rb`, même CRC32 que
`F.crc32` de Spark). Répartition mesurée : entre 4 356 et 4 604 lignes par valeur de sel.

On n'indexe que les requêtes en erreur 5xx : c'est sur elles que portent les demandes de support. La
colonne `hdfs_partition` donne le dossier Parquet où lire l'événement complet.

## 4.3 Pas de copie complète

| Donnée | Dans HBase ? |
|---|---|
| 900 000 événements | non, ils restent dans `processed/events` (Parquet) |
| Agrégats horaires | oui, 25 920 lignes |
| Incidents | oui, 40 lignes |
| Heures dégradées | oui, 850 lignes |
| Requêtes 5xx | index de 71 619 lignes, avec un lien vers HDFS |
| **Total** | **98 429 lignes, soit 10,9 pour 100 événements** (mesuré par `05_verify.sh`) |

## 4.4 Chargement

1. Spark (`serving.py`) calcule les RowKey et écrit un TSV par table dans
   `processed/serving/hbase/<table>/`. L'en-tête du TSV donne `famille:qualifier`.
2. `04_hbase.sh` recrée les tables (`01_create_tables.rb`), rapatrie chaque TSV
   (`hdfs dfs -getmerge`) puis lance `load_tsv.rb`.
3. `load_tsv.rb` utilise l'API Java `BufferedMutator` depuis le shell HBase : les `Put` sont envoyés
   par lots, sans job MapReduce à configurer. Les valeurs vides ne sont pas écrites.
4. `05_verify.sh` compare le nombre de lignes HBase (`count`) au nombre de lignes exportées.

Les RowKey ne sont définies qu'à un seul endroit (Spark). Le shell les recalcule pour la lecture
avec la même formule.

Pour un volume beaucoup plus gros, on remplacerait l'étape 3 par `ImportTsv` avec
`-Dimporttsv.bulk.output`, qui génère des HFiles chargées ensuite avec `completebulkload`.

## 4.5 Limites du modèle

- **Pas d'index secondaire** : pour chercher les incidents d'une équipe, il faut scanner
  `vigie:incident` en entier (ici 40 lignes) ou passer par Hive. Avec du volume, on ajouterait une
  table `team#reverse_ts → incident_id`.
- **Dénormalisation** : `sla_feed` duplique une partie de `app_health`. Les deux tables sont
  rechargées ensemble, mais rien ne garantit leur cohérence si l'une est modifiée seule.
- **Fraîcheur** : HBase est alimenté en batch à la fin du job Spark, ce n'est pas du temps réel.
  Pour passer au temps réel, il faudrait un flux (Kafka + Spark Structured Streaming) qui écrit dans
  les mêmes tables.
- **Sel fixe** : passer de 16 à 32 sels change toutes les clés de `request_idx` et impose un
  rechargement complet.
- **Scan par période sur sla_feed** : comme le temps vient en premier dans la clé, les écritures
  récentes se concentrent sur une région. Ce n'est pas gênant avec 850 lignes chargées en batch, mais
  à fort débit il faudrait saler cette clé aussi.
- **Docker** : un seul RegionServer, le pré-découpage n'a donc pas d'effet mesurable en local. Il
  prend son sens sur le cluster.

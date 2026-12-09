# 7. Exécution sous Docker (conteneur tp-hadoop du cours)

Exécution complète du pipeline Spark dans le conteneur `tp-hadoop` (Hadoop 3.3.6, Spark 3.5.8),
lancé depuis Docker Desktop sur macOS, le 9 décembre 2026.

## 7.1 Problèmes rencontrés et corrections

| # | Symptôme | Cause | Correction |
|---|---|---|---|
| 1 | `mkdir: '/user/hadoop/datalake/reference/*': No such file or directory`, ingestion arrêtée avant les logs | le dossier copié dans le conteneur n'était pas le data lake complet du projet 08 (pas de `reference/`) ; le script ne gérait pas ce cas | recopie du bon dossier (`datalake08`) et script d'ingestion rendu robuste : référentiels en dossiers ou en fichiers à plat, arrêt avec un message clair s'il n'y en a aucun |
| 2 | `ExecutorLostFailure ... Exit status: 137`, puis `FetchFailed` | exécuteur YARN tué par manque de mémoire : Docker Desktop n'avait que 3,7 Go pour HDFS, YARN, Hive, HBase et Spark | cache du lot sur disque (`spark.vigie.persistLevel=DISK_ONLY`) et une seule tâche à la fois par exécuteur (`--executor-cores 1`) ; profil `local[2]` de secours documenté |
| 3 | `KO HiveServer2 injoignable` au premier `00_check_env.sh` | HiveServer2 met plusieurs minutes à démarrer après le conteneur | relancer le contrôle quelques minutes plus tard |

Le run en échec (n°2) reste tracé dans `audit/runs` avec le statut `FAILED` et son message
d'erreur : c'est le rôle de l'audit d'exécution.

## 7.2 Ingestion

| Mesure | Valeur |
|---|---|
| Zone raw déposée | 292,7 Mo (90 journées) |
| Référentiels | 6 dossiers, 6 Ko |
| Snapshot HDFS de raw | créé (`hdfs dfs -ls /user/hadoop/datalake/raw/.snapshot`) |

## 7.3 Run Spark sur YARN

`run_id = 20261209T183439Z-5124d5` · master `yarn` · 1 exécuteur, 1 cœur, 600 Mo · statut **SUCCESS**

| Étape | Périmètre | Durée | Résultat |
|---|---|---|---|
| refine | 2025-12 | 58,0 s | 310 000 lignes lues, 0 rejet, 310 000 flaggées (F01), 0 rejeu |
| refine | 2026-01 | 50,2 s | 310 000 lignes, 0 rejet, 126 045 flaggées, **31 journées rejouées** |
| refine | 2026-02 | 47,3 s | 280 000 lignes, 0 rejet, 11 078 flaggées, **28 journées rejouées** |
| kpi | 2026-01 | 16,4 s | 8 928 heures, 286 dégradées, 372 jours-application |
| detect | 2026-01 | 10,8 s | 16 incidents, **0 unique** |
| kpi | 2026-02 | 13,6 s | 8 064 heures, 266 dégradées, 336 jours-application |
| detect | 2026-02 | 10,2 s | 11 incidents, **0 unique** |
| changes | global | 6,9 s | 48 déploiements, 48 STABLE |
| serve | export HBase | 5,8 s | incident 40 · app_health 25 920 · sla_feed 850 · request_idx 71 619 |

Décembre : 13 incidents, tous uniques (2 MAJEUR, 6 SIGNIFICATIF, 5 MINEUR).
Réconciliation avec le manifeste : 0 écart sur les 90 fichiers.

## 7.4 Fichiers produits (inventaire du run)

| Jeu de données | Partitions | Fichiers | Taille |
|---|---|---|---|
| events | 90 | 90 | 82,06 Mo |
| app_hourly_health | 3 | 3 | 0,70 Mo |
| app_daily_kpi | 3 | 3 | 0,09 Mo |
| team_daily_kpi | 3 | 3 | 0,04 Mo |
| incidents | 3 | 3 | 0,04 Mo |
| deployment_impact | 1 | 1 | 0,01 Mo |
| team_delivery_metrics | 1 | 1 | < 0,01 Mo |
| exports HBase | 4 | 4 | 15,35 Mo |

Un fichier par partition partout : pas de petits fichiers. 292,7 Mo de CSV deviennent 82 Mo
de Parquet pour les événements.

## 7.5 Conclusion

Les résultats obtenus sous Docker sont **identiques** à ceux du développement en local
(mêmes volumes, mêmes 40 incidents dont 13 uniques, mêmes 48 verdicts, mêmes exports HBase).
Le pipeline est donc déterministe et ne dépend pas de l'environnement d'exécution.
La seule différence est le réglage mémoire, propre au conteneur.
